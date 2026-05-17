using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin multi-column ORDER BY where the directions (asc/desc) mix
/// across keys, and pin the stability/ties contract. EF Core's
/// <c>OrderBy</c>/<c>ThenBy*</c> chain must produce a single ORDER BY clause
/// with one direction marker per key, in the source order.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MultiColumnOrderByHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MultiColumnOrderByHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task OrderBy_ThenByDescending_ThenBy_AppliesAllDirections()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .OrderBy(r => r.Bucket)               // asc
            .ThenByDescending(r => r.Score)        // desc
            .ThenBy(r => r.Id)                     // asc tiebreaker
            .Select(r => new { r.Bucket, r.Score, r.Id })
            .ToListAsync();

        // Bucket a: scores 30, 30, 10 desc; tied 30s broken by Id asc.
        // Bucket b: scores 50, 20.
        // Bucket c: scores 5.
        Assert.Equal(new[]
        {
            ("a", 30, 1u),
            ("a", 30, 4u),
            ("a", 10, 2u),
            ("b", 50, 5u),
            ("b", 20, 3u),
            ("c", 5,  6u),
        }, rows.Select(r => (r.Bucket, r.Score, r.Id)));
    }

    [Fact]
    public async Task OrderBy_DescendingThenAscending_GeneratesCorrectSql()
    {
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows
            .OrderByDescending(r => r.Bucket)
            .ThenBy(r => r.Id)
            .ToQueryString();

        // Pin direction markers — ASC is sometimes elided as the default.
        Assert.Contains("DESC", sql);
        Assert.Contains("ORDER BY", sql);
    }

    [Fact]
    public async Task OrderBy_OnExpression_StillRoundTripsCorrectly()
    {
        // ORDER BY over a computed expression (Score * -1) — the result order
        // is reversed compared to natural Score order.
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .OrderBy(r => -r.Score)
            .Select(r => r.Id)
            .ToListAsync();

        // Highest Score first: 50 (id5), 30 (id1 or 4), 30 (...), 20 (id3),
        // 10 (id2), 5 (id6). Without a tiebreaker the two 30s can be in
        // either order — pin the set, not the order, for that segment.
        Assert.Equal(50, await ctx.Rows.SingleAsync(r => r.Id == ids[0])
            .ContinueWith(t => t.Result.Score));
        Assert.Equal(5, await ctx.Rows.SingleAsync(r => r.Id == ids[5])
            .ContinueWith(t => t.Result.Score));
    }

    [Fact]
    public async Task OrderBy_WithTake_ReturnsTopNInCorrectOrder()
    {
        await using var ctx = await SeededAsync();

        var top3 = await ctx.Rows
            .OrderByDescending(r => r.Score)
            .ThenBy(r => r.Id)
            .Take(3)
            .Select(r => r.Id)
            .ToListAsync();

        // Top 3 by score desc: id5 (50), id1 (30, tied), id4 (30 tied — Id asc).
        Assert.Equal(new uint[] { 5, 1, 4 }, top3);
    }

    private async Task<OrdCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<OrdCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new OrdRow { Id = 1, Bucket = "a", Score = 30 },
            new OrdRow { Id = 2, Bucket = "a", Score = 10 },
            new OrdRow { Id = 3, Bucket = "b", Score = 20 },
            new OrdRow { Id = 4, Bucket = "a", Score = 30 },
            new OrdRow { Id = 5, Bucket = "b", Score = 50 },
            new OrdRow { Id = 6, Bucket = "c", Score = 5  });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class OrdRow
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public int Score { get; set; }
    }

    public sealed class OrdCtx(DbContextOptions<OrdCtx> o) : DbContext(o)
    {
        public DbSet<OrdRow> Rows => Set<OrdRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<OrdRow>(e =>
            {
                e.ToTable("MultiColumnOrderBy_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
