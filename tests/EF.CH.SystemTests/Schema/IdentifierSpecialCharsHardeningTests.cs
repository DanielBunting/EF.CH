using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin identifier-quoting behaviour for column and table names that
/// contain non-alphanumeric characters. <see cref="ReservedKeywordIdentifierTests"/>
/// covered SQL keywords; this file covers the orthogonal axis of *characters*
/// that need escaping inside the identifier itself — hyphens, dots, quotes,
/// spaces. The escape contract must keep round-trips byte-identical and not
/// silently strip or substitute the character.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class IdentifierSpecialCharsHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public IdentifierSpecialCharsHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ColumnNameWithSpace_RoundTrips()
    {
        await using var ctx = TestContextFactory.Create<SpaceCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new SpaceRow { Id = 1, ValueWithSpace = "hello" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync();
        Assert.Equal("hello", row.ValueWithSpace);

        var colType = await RawClickHouse.ColumnTypeAsync(Conn,
            "SpecialColumnNames", "Some Value Column");
        Assert.Equal("String", colType);
    }

    [Fact]
    public async Task ColumnNameWithHyphen_RoundTrips()
    {
        await using var ctx = TestContextFactory.Create<HyphenCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new HyphenRow { Id = 1, KebabName = "kebab-value" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync();
        Assert.Equal("kebab-value", row.KebabName);

        var colType = await RawClickHouse.ColumnTypeAsync(Conn,
            "HyphenColumnNames", "kebab-case-column");
        Assert.Equal("String", colType);
    }

    [Fact]
    public async Task TableNameWithHyphen_DdlAndQueryWork()
    {
        await using var ctx = TestContextFactory.Create<HyphenTableCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new HyphenTableRow { Id = 1, Value = "x" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var rows = await ctx.Rows.ToListAsync();
        Assert.Single(rows);

        // Confirm the table was created under the hyphenated name (not renamed).
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "hyphen-table-name"));
    }

    [Fact]
    public async Task ColumnNameWithDot_RoundTrips()
    {
        // ClickHouse uses '.' for Nested-column subfield access. A user
        // column literally named "with.dot" must still work — the identifier
        // quoter must wrap it so the dot is part of the name, not a path.
        await using var ctx = TestContextFactory.Create<DotCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new DotRow { Id = 1, DottedName = "dotted" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync();
        Assert.Equal("dotted", row.DottedName);
    }

    public sealed class SpaceRow
    {
        public uint Id { get; set; }
        public string ValueWithSpace { get; set; } = string.Empty;
    }

    public sealed class SpaceCtx(DbContextOptions<SpaceCtx> o) : DbContext(o)
    {
        public DbSet<SpaceRow> Rows => Set<SpaceRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<SpaceRow>(e =>
            {
                e.ToTable("SpecialColumnNames");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.ValueWithSpace).HasColumnName("Some Value Column");
            });
    }

    public sealed class HyphenRow
    {
        public uint Id { get; set; }
        public string KebabName { get; set; } = string.Empty;
    }

    public sealed class HyphenCtx(DbContextOptions<HyphenCtx> o) : DbContext(o)
    {
        public DbSet<HyphenRow> Rows => Set<HyphenRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<HyphenRow>(e =>
            {
                e.ToTable("HyphenColumnNames");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.KebabName).HasColumnName("kebab-case-column");
            });
    }

    public sealed class HyphenTableRow
    {
        public uint Id { get; set; }
        public string Value { get; set; } = string.Empty;
    }

    public sealed class HyphenTableCtx(DbContextOptions<HyphenTableCtx> o) : DbContext(o)
    {
        public DbSet<HyphenTableRow> Rows => Set<HyphenTableRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<HyphenTableRow>(e =>
            {
                e.ToTable("hyphen-table-name");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    public sealed class DotRow
    {
        public uint Id { get; set; }
        public string DottedName { get; set; } = string.Empty;
    }

    public sealed class DotCtx(DbContextOptions<DotCtx> o) : DbContext(o)
    {
        public DbSet<DotRow> Rows => Set<DotRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DotRow>(e =>
            {
                e.ToTable("DotColumnNames");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.DottedName).HasColumnName("with.dot");
            });
    }
}
