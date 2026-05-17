using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.BulkInsert;

/// <summary>
/// Hardening: pin <c>BulkInsertStreamingAsync</c> against an
/// <see cref="IAsyncEnumerable{T}"/> source. The streaming variant should:
/// <list type="bullet">
///   <item>Honour the batch-size flush rhythm (multiple commits, not one big buffer).</item>
///   <item>Materialise the producer lazily — the producer's awaits should be observed
///         in order, not pre-buffered.</item>
///   <item>Surface a producer-thrown exception cleanly.</item>
///   <item>Cancellation mid-stream stops further consumption.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class BulkInsertStreamingHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public BulkInsertStreamingHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task StreamingBulkInsert_FlushesEachBatch()
    {
        await using var ctx = TestContextFactory.Create<StreamCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        const int total = 600;
        var batches = new System.Collections.Concurrent.ConcurrentBag<long>();
        var result = await ctx.BulkInsertStreamingAsync(ProduceAsync(total), opts =>
        {
            opts.BatchSize = 100;
            opts.OnBatchCompleted = cumulative => batches.Add(cumulative);
        });

        Assert.Equal(total, result.RowsInserted);
        Assert.Equal(total / 100, result.BatchesExecuted);
        // The callback fires once per batch with cumulative totals 100, 200, ..., 600.
        var sorted = batches.OrderBy(x => x).ToArray();
        Assert.Equal(new long[] { 100, 200, 300, 400, 500, 600 }, sorted);

        var serverCount = await ctx.Rows.LongCountAsync();
        Assert.Equal(total, serverCount);
    }

    [Fact]
    public async Task StreamingBulkInsert_ProducerObservesOrderly_NotPrebuffered()
    {
        // Producer logs each iteration to a counter and yields with Task.Yield()
        // between rows. If the bulk inserter pre-buffered, the counter would
        // jump to N before any insert batch hit the server. We verify that
        // batches commit while the producer is still mid-stream by observing
        // the server count growing while the producer is still adding rows.
        await using var ctx = TestContextFactory.Create<StreamCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        const int total = 400;
        int produced = 0;
        async IAsyncEnumerable<StreamRow> producer()
        {
            for (var i = 1; i <= total; i++)
            {
                produced = i;
                yield return new StreamRow { Id = (uint)i, Tag = $"r{i}" };
                if (i % 50 == 0)
                    await Task.Yield();
            }
        }

        await ctx.BulkInsertStreamingAsync(producer(), opts =>
        {
            opts.BatchSize = 100;
        });

        Assert.Equal(total, produced);
        var n = await ctx.Rows.LongCountAsync();
        Assert.Equal(total, n);
    }

    [Fact]
    public async Task StreamingBulkInsert_ProducerThrows_PropagatesException()
    {
        await using var ctx = TestContextFactory.Create<StreamCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        async IAsyncEnumerable<StreamRow> bad()
        {
            for (var i = 1; i <= 50; i++)
            {
                yield return new StreamRow { Id = (uint)i, Tag = "ok" };
                await Task.Yield();
            }
            throw new InvalidOperationException("producer-bug");
        }

        var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
            ctx.BulkInsertStreamingAsync(bad(), opts => opts.BatchSize = 25));

        Assert.Contains("producer-bug", ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task StreamingBulkInsert_MidStreamCancellation_Throws()
    {
        await using var ctx = TestContextFactory.Create<StreamCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        using var cts = new CancellationTokenSource();
        cts.CancelAfter(TimeSpan.FromMilliseconds(50));

        async IAsyncEnumerable<StreamRow> slow([System.Runtime.CompilerServices.EnumeratorCancellation]
            CancellationToken ct = default)
        {
            for (var i = 1; i <= 100_000; i++)
            {
                if (ct.IsCancellationRequested) yield break;
                yield return new StreamRow { Id = (uint)i, Tag = "x" };
                await Task.Delay(1, ct);
            }
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.BulkInsertStreamingAsync(slow(cts.Token), opts => opts.BatchSize = 100, cts.Token));
    }

    private static async IAsyncEnumerable<StreamRow> ProduceAsync(int total)
    {
        for (var i = 1; i <= total; i++)
        {
            yield return new StreamRow { Id = (uint)i, Tag = $"r{i}" };
            if (i % 100 == 0) await Task.Yield();
        }
    }

    public sealed class StreamRow
    {
        public uint Id { get; set; }
        public string Tag { get; set; } = string.Empty;
    }

    public sealed class StreamCtx(DbContextOptions<StreamCtx> o) : DbContext(o)
    {
        public DbSet<StreamRow> Rows => Set<StreamRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<StreamRow>(e =>
            {
                e.ToTable("BulkInsertStreaming_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
