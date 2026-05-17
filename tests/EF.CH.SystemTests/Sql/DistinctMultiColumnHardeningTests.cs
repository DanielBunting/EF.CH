using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>SELECT DISTINCT</c> over composite projections. LINQ's
/// <c>Distinct()</c> applied after a multi-column <c>Select</c> must produce
/// row-level distinctness, not per-column distinctness. The emitted SQL is
/// <c>SELECT DISTINCT a, b FROM ...</c>; a regression that splits this into
/// per-column DISTINCT would yield wrong row counts.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DistinctMultiColumnHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DistinctMultiColumnHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DistinctOver_TwoColumns_DeduplicatesRowPairs()
    {
        await using var ctx = await SeededAsync();

        var pairs = await ctx.Rows
            .Select(r => new { r.Bucket, r.Color })
            .Distinct()
            .OrderBy(x => x.Bucket).ThenBy(x => x.Color)
            .ToListAsync();

        // Unique (Bucket, Color) pairs from the seed:
        // (a, blue), (a, red), (b, blue), (b, red), (c, green).
        Assert.Equal(5, pairs.Count);
        Assert.Equal(("a", "blue"), (pairs[0].Bucket, pairs[0].Color));
        Assert.Equal(("c", "green"), (pairs[4].Bucket, pairs[4].Color));
    }

    [Fact]
    public async Task DistinctOver_ThreeColumns_DeduplicatesByCompositeKey()
    {
        await using var ctx = await SeededAsync();

        var triples = await ctx.Rows
            .Select(r => new { r.Bucket, r.Color, r.Size })
            .Distinct()
            .ToListAsync();

        // Seed: 8 rows, rows 6 and 7 are both duplicates of row 2's (a,blue,M).
        // Distinct triples are rows 1, 2, 3, 4, 5, 8 → 6 unique tuples.
        Assert.Equal(6, triples.Count);
    }

    [Fact]
    public async Task DistinctCount_OnCompositeProjection_ReturnsRowPairCount()
    {
        await using var ctx = await SeededAsync();

        var n = await ctx.Rows
            .Select(r => new { r.Bucket, r.Color })
            .Distinct()
            .CountAsync();

        Assert.Equal(5, n);
    }

    [Fact]
    public async Task DistinctSql_EmitsSelectDistinct()
    {
        // Pin emission: the SQL contains SELECT DISTINCT at the projection
        // level. EF Core may wrap the distinct projection in an outer SELECT
        // that mentions DISTINCT in a header comment as well — pin only that
        // SELECT DISTINCT appears, not the exact occurrence count.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Select(r => new { r.Bucket, r.Color }).Distinct().ToQueryString();
        Assert.Contains("SELECT DISTINCT", sql, StringComparison.OrdinalIgnoreCase);
    }

    private async Task<DistMcCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<DistMcCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new DistMcRow { Id = 1, Bucket = "a", Color = "red",   Size = "S" },
            new DistMcRow { Id = 2, Bucket = "a", Color = "blue",  Size = "M" },
            new DistMcRow { Id = 3, Bucket = "b", Color = "red",   Size = "L" },
            new DistMcRow { Id = 4, Bucket = "b", Color = "blue",  Size = "S" },
            new DistMcRow { Id = 5, Bucket = "c", Color = "green", Size = "M" },
            new DistMcRow { Id = 6, Bucket = "a", Color = "blue",  Size = "M" }, // dup of #2
            new DistMcRow { Id = 7, Bucket = "a", Color = "blue",  Size = "M" }, // dup of #2
            new DistMcRow { Id = 8, Bucket = "a", Color = "red",   Size = "L" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class DistMcRow
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public string Color { get; set; } = string.Empty;
        public string Size { get; set; } = string.Empty;
    }

    public sealed class DistMcCtx(DbContextOptions<DistMcCtx> o) : DbContext(o)
    {
        public DbSet<DistMcRow> Rows => Set<DistMcRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DistMcRow>(e =>
            {
                e.ToTable("DistinctMultiColumn_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
