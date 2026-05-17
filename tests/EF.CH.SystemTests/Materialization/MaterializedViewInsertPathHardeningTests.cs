using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Materialization;

/// <summary>
/// Hardening: pin that materialized views fire correctly across all source-INSERT
/// code paths, not just <c>SaveChangesAsync</c>. Existing
/// <see cref="MaterializedViewPopulateAndChainTests"/> covers SaveChanges-driven
/// inserts; this file extends to:
/// <list type="bullet">
///   <item><c>BulkInsertAsync</c> on the source table — does ClickHouse's MV trigger
///         attach to the bulk-insert path the same way? Bulk inserts use
///         <c>FORMAT Values</c> / similar pipelines that historically have differed
///         from normal INSERT statements.</item>
///   <item>MV with a WHERE filter — rows that fail the filter must not land in the
///         target table.</item>
///   <item>Empty source insert (no rows) — MV must remain empty, not produce a
///         spurious 0-count row.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MaterializedViewInsertPathHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MaterializedViewInsertPathHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task BulkInsert_OnSource_PopulatesMaterializedView()
    {
        await using var ctx = TestContextFactory.Create<MvCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rng = new Random(7);
        var events = Enumerable.Range(0, 600).Select(i => new SourceEvent
        {
            Id = Guid.NewGuid(),
            At = new DateTime(2026, 5, 10, i / 60, i % 60, 0, DateTimeKind.Utc),
            Bucket = rng.Next(0, 3) switch { 0 => "a", 1 => "b", _ => "c" },
        }).ToList();

        var result = await ctx.SourceEvents.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = 200;
        });
        Assert.Equal(600, result.RowsInserted);

        await RawClickHouse.SettleMaterializationAsync(Conn, "MvHardeningTarget");

        // The MV groups by Bucket. Every source row must land in exactly one
        // target row's group — verify the aggregated count matches.
        var total = await RawClickHouse.ScalarAsync<long>(Conn,
            "SELECT toInt64(countMerge(Cnt)) FROM \"MvHardeningTarget\"");
        Assert.Equal(600L, total);
    }

    [Fact]
    public async Task SaveChanges_OnSource_RespectsMaterializedViewFilter()
    {
        // The MV is defined `WHERE Bucket != 'skip'` (see ConfigureMvFiltered).
        // Source rows with Bucket = "skip" must NOT appear in the target.
        await using var ctx = TestContextFactory.Create<MvFilteredCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.FilteredSourceEvents.AddRange(
            new FilteredSourceEvent { Id = Guid.NewGuid(), At = DateTime.UtcNow, Bucket = "keep" },
            new FilteredSourceEvent { Id = Guid.NewGuid(), At = DateTime.UtcNow, Bucket = "skip" },
            new FilteredSourceEvent { Id = Guid.NewGuid(), At = DateTime.UtcNow, Bucket = "keep" },
            new FilteredSourceEvent { Id = Guid.NewGuid(), At = DateTime.UtcNow, Bucket = "skip" });
        await ctx.SaveChangesAsync();

        await RawClickHouse.SettleMaterializationAsync(Conn, "MvFilteredTarget");

        // 4 source rows, 2 with "skip" filtered out → 2 target rows merged into
        // 1 group ("keep").
        var rows = await RawClickHouse.RowsAsync(Conn,
            "SELECT Bucket, toInt64(countMerge(Cnt)) AS Total FROM \"MvFilteredTarget\" GROUP BY Bucket ORDER BY Bucket");
        Assert.Single(rows);
        Assert.Equal("keep", rows[0]["Bucket"]);
        Assert.Equal(2L, Convert.ToInt64(rows[0]["Total"]));
    }

    [Fact]
    public async Task NoInsert_OnSource_LeavesMaterializedViewEmpty()
    {
        // Edge case: zero source rows, no INSERT issued. The MV target must
        // be empty — not "1 row with default zero values".
        await using var ctx = TestContextFactory.Create<MvCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rowCount = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM \"MvHardeningTarget\"");
        Assert.Equal(0UL, rowCount);
    }

    public sealed class SourceEvent
    {
        public Guid Id { get; set; }
        public DateTime At { get; set; }
        public string Bucket { get; set; } = string.Empty;
    }

    public sealed class BucketCount
    {
        public string Bucket { get; set; } = string.Empty;
        public byte[] Cnt { get; set; } = Array.Empty<byte>();
    }

    public sealed class MvCtx(DbContextOptions<MvCtx> o) : DbContext(o)
    {
        public DbSet<SourceEvent> SourceEvents => Set<SourceEvent>();
        public DbSet<BucketCount> Targets => Set<BucketCount>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<SourceEvent>(e =>
            {
                e.ToTable("MvHardeningSource");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => new { x.At, x.Id });
            });

            mb.Entity<BucketCount>(e =>
            {
                e.ToTable("MvHardeningTarget");
                e.HasNoKey();
                e.UseAggregatingMergeTree(x => x.Bucket);
                e.Property(x => x.Cnt).HasAggregateFunction("count", typeof(ulong));
            });

            mb.MaterializedView<BucketCount>()
                .From<SourceEvent>()
                .DefinedAs(src => src
                    .GroupBy(s => s.Bucket)
                    .Select(g => new BucketCount
                    {
                        Bucket = g.Key,
                        Cnt = g.CountState(),
                    }));
        }
    }

    public sealed class FilteredSourceEvent
    {
        public Guid Id { get; set; }
        public DateTime At { get; set; }
        public string Bucket { get; set; } = string.Empty;
    }

    public sealed class MvFilteredCtx(DbContextOptions<MvFilteredCtx> o) : DbContext(o)
    {
        public DbSet<FilteredSourceEvent> FilteredSourceEvents => Set<FilteredSourceEvent>();
        public DbSet<BucketCount> FilteredTargets => Set<BucketCount>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<FilteredSourceEvent>(e =>
            {
                e.ToTable("MvFilteredSource");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => new { x.At, x.Id });
            });

            mb.Entity<BucketCount>(e =>
            {
                e.ToTable("MvFilteredTarget");
                e.HasNoKey();
                e.UseAggregatingMergeTree(x => x.Bucket);
                e.Property(x => x.Cnt).HasAggregateFunction("count", typeof(ulong));
            });

            mb.MaterializedView<BucketCount>()
                .From<FilteredSourceEvent>()
                .DefinedAs(src => src
                    .Where(s => s.Bucket != "skip")
                    .GroupBy(s => s.Bucket)
                    .Select(g => new BucketCount
                    {
                        Bucket = g.Key,
                        Cnt = g.CountState(),
                    }));
        }
    }
}
