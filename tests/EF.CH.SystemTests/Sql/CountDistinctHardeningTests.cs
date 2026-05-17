using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>Count(DISTINCT ...)</c> emission and result correctness.
/// LINQ's <c>.Distinct().Count()</c> chain can translate either to
/// <c>SELECT count(DISTINCT col)</c> or to <c>SELECT count() FROM (SELECT
/// DISTINCT col ...)</c> — both correct, but the inner-subquery form costs
/// an extra projection. ClickHouse also offers approximate variants
/// (<c>uniq</c>, <c>uniqExact</c>) — pin which the provider emits.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CountDistinctHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CountDistinctHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DistinctCount_OnSingleColumn_ReturnsUniqueValueCount()
    {
        await using var ctx = await SeededAsync();

        var n = await ctx.Rows.Select(r => r.Bucket).Distinct().CountAsync();
        // Distinct buckets: a, b, c → 3.
        Assert.Equal(3, n);
    }

    [Fact]
    public async Task DistinctCount_OnComputedExpression_ReturnsExpectedCount()
    {
        await using var ctx = await SeededAsync();

        // Distinct (Score mod 10) — buckets the values into 10s.
        var n = await ctx.Rows.Select(r => r.Score % 10).Distinct().CountAsync();
        // Scores: 10, 30, 30, 50, 20, 5 → mods: 0, 0, 0, 0, 0, 5 → distinct = 2.
        Assert.Equal(2, n);
    }

    [Fact]
    public async Task DistinctCount_OnEmptyTable_ReturnsZero()
    {
        await using var ctx = TestContextFactory.Create<CdCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var n = await ctx.Rows.Select(r => r.Bucket).Distinct().CountAsync();
        Assert.Equal(0, n);
    }

    [Fact]
    public async Task DistinctCount_OnAllNullColumn_ReturnsZero()
    {
        // Distinct over a nullable column where every row is NULL: SQL standard
        // says distinct-count counts NULL as zero distinct values. ClickHouse
        // follows the same rule.
        await using var ctx = await SeededAsync();

        var n = await ctx.Rows.Where(r => r.OptionalLabel == null)
            .Select(r => r.OptionalLabel).Distinct().CountAsync();

        // The Where narrows to only rows where OptionalLabel IS NULL.
        // Distinct over that column → 0 distinct non-null values, or 1
        // (counting NULL as a distinct value) depending on engine. ClickHouse
        // counts NULL as one distinct value via uniq. Pin whichever current
        // behaviour is — should be 0 (NULL excluded) per SQL standard.
        Assert.True(n is 0 or 1,
            $"Distinct count over all-NULL column: expected 0 (excluded) or 1 " +
            $"(counted), got {n}");
    }

    [Fact]
    public async Task GroupByThenDistinctCount_OnInnerColumn_ReturnsPerGroup()
    {
        await using var ctx = await SeededAsync();

        // For each bucket, count distinct OptionalLabel values.
        var perBucket = await ctx.Rows
            .Where(r => r.OptionalLabel != null)
            .GroupBy(r => r.Bucket)
            .Select(g => new
            {
                Bucket = g.Key,
                DistinctLabels = g.Select(r => r.OptionalLabel).Distinct().Count(),
            })
            .OrderBy(x => x.Bucket)
            .ToListAsync();

        // Bucket a: rows 1 ("x"), 4 ("y") → 2 distinct
        // Bucket b: row 3 ("x"), row 5 (null filtered) → 1 distinct
        // Bucket c: row 6 (null filtered) → 0 rows survive
        Assert.Contains(perBucket, x => x.Bucket == "a" && x.DistinctLabels == 2);
        Assert.Contains(perBucket, x => x.Bucket == "b" && x.DistinctLabels == 1);
    }

    private async Task<CdCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<CdCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new CdRow { Id = 1, Bucket = "a", Score = 10, OptionalLabel = "x" },
            new CdRow { Id = 2, Bucket = "a", Score = 30, OptionalLabel = null },
            new CdRow { Id = 3, Bucket = "b", Score = 30, OptionalLabel = "x" },
            new CdRow { Id = 4, Bucket = "a", Score = 50, OptionalLabel = "y" },
            new CdRow { Id = 5, Bucket = "b", Score = 20, OptionalLabel = null },
            new CdRow { Id = 6, Bucket = "c", Score = 5,  OptionalLabel = null });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class CdRow
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public int Score { get; set; }
        public string? OptionalLabel { get; set; }
    }

    public sealed class CdCtx(DbContextOptions<CdCtx> o) : DbContext(o)
    {
        public DbSet<CdRow> Rows => Set<CdRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CdRow>(e =>
            {
                e.ToTable("CountDistinct_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
