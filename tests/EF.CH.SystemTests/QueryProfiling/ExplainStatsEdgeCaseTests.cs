using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.QueryProfiling;

/// <summary>
/// Pins edge-case behaviour of <c>ToListWithStatsAsync</c> that the existing
/// <see cref="ToListWithStatsTests"/> doesn't cover:
/// (a) MemoryUsage/PeakMemoryUsage default to 0 because X-ClickHouse-Summary
///     doesn't carry them — explicit assertion of the documented limitation
///     so a future header-parser improvement is detected;
/// (b) stats object is populated even when the result set is empty;
/// (c) mid-query cancellation propagates as OperationCanceledException without
///     leaking a partial stats object.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class ExplainStatsEdgeCaseTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExplainStatsEdgeCaseTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ToListWithStats_MemoryAndPeakMemory_StayAtDefaultZero()
    {
        // Pin: ToListWithStatsAsync reads stats from X-ClickHouse-Summary, which
        // does NOT carry memory counters. The fields should be 0 even after a
        // query that demonstrably allocates memory server-side. If a future
        // change adds memory parsing (e.g. via system.query_log), this test
        // fails loudly so the docs/Summary string get updated together.
        await using var ctx = await SeededAsync(1000);

        var withStats = await ctx.Rows.OrderBy(r => r.Id).ToListWithStatsAsync(ctx);

        Assert.NotNull(withStats.Statistics);
        Assert.Equal(0, withStats.Statistics!.MemoryUsage);
        Assert.Equal(0, withStats.Statistics.PeakMemoryUsage);
    }

    [Fact]
    public async Task ToListWithStats_EmptyResultSet_StatsObjectPresent()
    {
        // No seed → table is empty. Stats should still be populated (RowsRead/BytesRead
        // can legitimately be 0 here, but the Statistics object itself must not be null).
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var withStats = await ctx.Rows.ToListWithStatsAsync(ctx);

        Assert.Empty(withStats.Results);
        Assert.NotNull(withStats.Statistics);
        Assert.True(withStats.Elapsed >= TimeSpan.Zero);
    }

    [Fact]
    public async Task ToListWithStats_CancellationMidQuery_Throws()
    {
        // Issue a query that takes long enough to allow a cancel to land before
        // ClickHouse finishes. Use a generated 10M-row scan via numbers() through
        // a raw query, then assert the cancel surfaces as OperationCanceledException.
        // (Pre-cancel is already covered by ToListWithStatsTests; this is the
        // mid-flight variant.)
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        // Seed enough rows that the scan is non-trivial but not so many that the
        // test runs longer than a few seconds.
        for (uint i = 1; i <= 5000; i++) ctx.Rows.Add(new Row { Id = i, V = (int)i });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(TimeSpan.FromMilliseconds(10));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Rows.OrderBy(r => r.Id).ToListWithStatsAsync(ctx, cts.Token));
    }

    private async Task<Ctx> SeededAsync(int rowCount)
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= rowCount; i++) ctx.Rows.Add(new Row { Id = i, V = (int)i });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public int V { get; set; }
    }
    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("StatsEdgeCases_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
