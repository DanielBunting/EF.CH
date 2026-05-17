using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin Dictionary indexer translation when querying a
/// <c>Map(String, Int64)</c> column. ClickHouse SQL allows
/// <c>m['key']</c> as a server-side projection / filter; LINQ expresses the
/// same via <c>row.Attributes["key"]</c>. The translator must produce the
/// map-subscript syntax — otherwise the user query falls back to client-side
/// evaluation (slow) or throws.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MapIndexerHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MapIndexerHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MapIndexer_InProjection_ReturnsValuePerRow()
    {
        await using var ctx = await SeededAsync();

        var values = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Attributes["score"])
            .ToListAsync();

        // row 1 score=10, row 2 score=20, row 3 has no "score" key → default 0.
        Assert.Equal(new long[] { 10, 20, 0 }, values);
    }

    [Fact]
    public async Task MapIndexer_InWhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => r.Attributes["score"] > 15)
            .Select(r => r.Id)
            .ToListAsync();

        // Only row 2 (score=20).
        Assert.Equal(new uint[] { 2 }, hits);
    }

    [Fact]
    public async Task MapIndexer_OnMissingKey_ReturnsClickHouseDefaultZero()
    {
        // ClickHouse Map[missing_key] returns the value-type's default —
        // 0 for Int64, "" for String. Pin this contract; users relying on
        // a sentinel value need to know.
        await using var ctx = await SeededAsync();

        var values = await ctx.Rows
            .Where(r => r.Id == 3)
            .Select(r => r.Attributes["nonexistent"])
            .ToListAsync();

        Assert.Single(values);
        Assert.Equal(0L, values[0]);
    }

    private async Task<MapIdxCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MapIdxCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MapIdxRow { Id = 1, Attributes = new() { ["score"] = 10, ["level"] = 1 } },
            new MapIdxRow { Id = 2, Attributes = new() { ["score"] = 20 } },
            new MapIdxRow { Id = 3, Attributes = new() { ["level"] = 5 } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MapIdxRow
    {
        public uint Id { get; set; }
        public Dictionary<string, long> Attributes { get; set; } = new();
    }

    public sealed class MapIdxCtx(DbContextOptions<MapIdxCtx> o) : DbContext(o)
    {
        public DbSet<MapIdxRow> Rows => Set<MapIdxRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MapIdxRow>(e =>
            {
                e.ToTable("MapIndexer_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Attributes).HasColumnType("Map(String, Int64)");
            });
    }
}
