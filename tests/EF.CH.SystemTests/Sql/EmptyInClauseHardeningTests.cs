using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin that <c>Where(x =&gt; emptyList.Contains(x.Id))</c> compiles
/// to SQL that ClickHouse accepts and returns zero rows. Empty-IN translation
/// has historically broken in EF Core providers in two distinct ways:
/// <list type="bullet">
///   <item>The provider emits <c>WHERE x IN ()</c> — a parse error on most engines.</item>
///   <item>The provider short-circuits client-side and skips the round-trip entirely,
///         which is faster but breaks <c>AsSplitQuery</c> + projection invariants.</item>
/// </list>
/// Pinning the actual behaviour here means a future change between the two
/// strategies is detected.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EmptyInClauseHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EmptyInClauseHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EmptyContains_OnIntId_ReturnsZeroRows_DoesNotThrow()
    {
        await using var ctx = await SeededAsync();

        var ids = Array.Empty<uint>();
        var rows = await ctx.Rows.Where(r => ids.Contains(r.Id)).ToListAsync();

        Assert.Empty(rows);
    }

    [Fact]
    public async Task EmptyContains_OnString_ReturnsZeroRows_DoesNotThrow()
    {
        await using var ctx = await SeededAsync();

        var tags = Array.Empty<string>();
        var rows = await ctx.Rows.Where(r => tags.Contains(r.Bucket)).ToListAsync();

        Assert.Empty(rows);
    }

    [Fact]
    public async Task EmptyContains_NegatedToNotIn_ReturnsAllRows()
    {
        // Pin: !ids.Contains(x.Id) with empty ids must return every row.
        // A naive translator that emits `Id NOT IN ()` would crash or return zero.
        await using var ctx = await SeededAsync();

        var ids = Array.Empty<uint>();
        var rows = await ctx.Rows.Where(r => !ids.Contains(r.Id)).ToListAsync();

        Assert.Equal(6, rows.Count);
    }

    [Fact]
    public async Task NonEmptyContains_FollowingEmptyOne_StillReturnsCorrectRows()
    {
        // Pin: the empty-Contains code path must not poison subsequent calls
        // sharing the same compiled query cache. Issue the empty case first,
        // then the populated case; the second must succeed normally.
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<uint>().Contains(r.Id)).ToListAsync();

        var ids = new uint[] { 1u, 3u, 5u };
        var rows = await ctx.Rows.Where(r => ids.Contains(r.Id)).OrderBy(r => r.Id).ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Equal(new uint[] { 1, 3, 5 }, rows.Select(r => r.Id));
    }

    [Fact]
    public async Task EmptyContains_InOr_StillReturnsRowsMatchingOtherBranch()
    {
        // Pin: (Id IN empty) OR (Bucket = 'b1') must reduce to the second
        // branch, returning the row(s) with Bucket = 'b1'.
        await using var ctx = await SeededAsync();

        var ids = Array.Empty<uint>();
        var rows = await ctx.Rows
            .Where(r => ids.Contains(r.Id) || r.Bucket == "b1")
            .OrderBy(r => r.Id)
            .ToListAsync();

        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Equal("b1", r.Bucket));
    }

    private async Task<Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new Row { Id = 1, Bucket = "b1" },
            new Row { Id = 2, Bucket = "b2" },
            new Row { Id = 3, Bucket = "b3" },
            new Row { Id = 4, Bucket = "b1" },
            new Row { Id = 5, Bucket = "b3" },
            new Row { Id = 6, Bucket = "b2" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("EmptyInClauseHardening_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
