using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin that ClickHouse SQL keywords used as entity/property names
/// round-trip through DDL, INSERT, and SELECT. The provider must always quote
/// identifiers — a future "optimisation" that skips quoting when the name
/// looks safe would silently break any user model with a property called
/// <c>Select</c>, <c>From</c>, <c>Order</c>, etc.
///
/// <para>
/// Identifiers tested:
/// <list type="bullet">
///   <item><c>Select</c> — clause keyword</item>
///   <item><c>From</c> — clause keyword</item>
///   <item><c>Order</c> / <c>Group</c> — partial-clause keywords</item>
///   <item><c>Table</c> — DDL keyword</item>
///   <item><c>Type</c> — column-type keyword</item>
///   <item><c>Default</c> — column-attribute keyword</item>
/// </list>
/// </para>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ReservedKeywordIdentifierTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ReservedKeywordIdentifierTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EntityWithKeywordPropertyNames_EnsureCreated_InsertSelectRoundTrip()
    {
        await using var ctx = TestContextFactory.Create<KeywordCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Items.AddRange(
            new KeywordItem
            {
                Id = 1,
                Select = "selected",
                From = "origin",
                Order = 10,
                Group = "g1",
                Table = "t1",
                Type = "k1",
                Default = "d1",
            },
            new KeywordItem
            {
                Id = 2,
                Select = "another",
                From = "elsewhere",
                Order = 20,
                Group = "g2",
                Table = "t2",
                Type = "k2",
                Default = "d2",
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // SELECT all — must round-trip every column without parse errors.
        var all = await ctx.Items.OrderBy(i => i.Id).ToListAsync();
        Assert.Equal(2, all.Count);
        Assert.Equal("selected", all[0].Select);
        Assert.Equal("origin", all[0].From);
        Assert.Equal(10, all[0].Order);
        Assert.Equal("g2", all[1].Group);
        Assert.Equal("d2", all[1].Default);
    }

    [Fact]
    public async Task QueryWithKeywordProperty_InWhereClause_FiltersServerSide()
    {
        await using var ctx = TestContextFactory.Create<KeywordCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Items.AddRange(
            new KeywordItem { Id = 1, Select = "a", Order = 1 },
            new KeywordItem { Id = 2, Select = "b", Order = 2 },
            new KeywordItem { Id = 3, Select = "c", Order = 3 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // Where on a keyword property.
        var sel = await ctx.Items.Where(i => i.Select == "b").ToListAsync();
        Assert.Single(sel);
        Assert.Equal(2u, sel[0].Id);

        // Order on a keyword property.
        var ordered = await ctx.Items.OrderByDescending(i => i.Order).Select(i => i.Id).ToListAsync();
        Assert.Equal(new uint[] { 3, 2, 1 }, ordered);
    }

    [Fact]
    public async Task EntityWithKeywordTableName_DdlAndQueryWork()
    {
        // Table name = "Select" — a top-level keyword. Quoting must be applied
        // everywhere the table name appears (FROM, INSERT INTO, etc.).
        await using var ctx = TestContextFactory.Create<KeywordTableCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Selects.Add(new SelectEntity { Id = 1, Value = "kw-table" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Selects.SingleAsync();
        Assert.Equal("kw-table", row.Value);

        // Confirm the table really exists under the keyword name (not silently renamed).
        var exists = await RawClickHouse.TableExistsAsync(Conn, "Select");
        Assert.True(exists);
    }

    public sealed class KeywordItem
    {
        public uint Id { get; set; }
        public string Select { get; set; } = string.Empty;
        public string From { get; set; } = string.Empty;
        public int Order { get; set; }
        public string Group { get; set; } = string.Empty;
        public string Table { get; set; } = string.Empty;
        public string Type { get; set; } = string.Empty;
        public string Default { get; set; } = string.Empty;
    }

    public sealed class KeywordCtx(DbContextOptions<KeywordCtx> o) : DbContext(o)
    {
        public DbSet<KeywordItem> Items => Set<KeywordItem>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<KeywordItem>(e =>
            {
                e.ToTable("KeywordPropertyItems");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    public sealed class SelectEntity
    {
        public uint Id { get; set; }
        public string Value { get; set; } = string.Empty;
    }

    public sealed class KeywordTableCtx(DbContextOptions<KeywordTableCtx> o) : DbContext(o)
    {
        public DbSet<SelectEntity> Selects => Set<SelectEntity>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<SelectEntity>(e =>
            {
                e.ToTable("Select"); // table name is a top-level SQL keyword
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
