using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.Tests.BulkInsert;

/// <summary>
/// Closes the slices the audit's P1-11 left open relative to the existing
/// <see cref="BulkInsertCallbackResilienceTests"/>. That file pins:
/// (a) sink receives the exception in sequential mode,
/// (b) the sink itself throwing is swallowed,
/// (c) a throwing callback does not abort parallel inserts.
///
/// What it does NOT pin — and what this file adds:
/// (1) the sink receives every callback exception under <i>parallel</i> mode,
/// (2) the sink is NOT invoked when no callback throws.
/// </summary>
public class BulkInsertOnCallbackExceptionSinkTests : IAsyncLifetime
{
    private readonly ClickHouseContainer _container = new ClickHouseBuilder()
        .WithImage("clickhouse/clickhouse-server:25.6")
        .Build();

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    [Fact]
    public async Task BulkInsert_Parallel_SinkReceivesEveryCallbackException()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        const int total = 800;
        const int batchSize = 100;
        var events = Enumerable.Range(0, total)
            .Select(i => new BulkEvent
            {
                Id = Guid.NewGuid(),
                EventTime = DateTime.UtcNow,
                EventType = "par-sink",
                Data = $"r{i}",
            })
            .ToList();

        var sinkExceptions = new List<Exception>();
        var result = await ctx.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = batchSize;
            opts.MaxDegreeOfParallelism = 4;
            opts.OnBatchCompleted = _ =>
                throw new InvalidOperationException("user callback bug");
            opts.OnCallbackException = ex =>
            {
                // Sink may be invoked from multiple workers concurrently.
                lock (sinkExceptions) sinkExceptions.Add(ex);
            };
        });

        Assert.Equal(total, result.RowsInserted);
        Assert.Equal(total / batchSize, result.BatchesExecuted);

        // Every callback throw must reach the sink, regardless of which worker
        // ran it. This is the parallel-mode pin: the previous sequential test
        // proves the sink wiring works; this test proves the wiring is
        // thread-safe and exception-complete under parallel batching.
        Assert.Equal(total / batchSize, sinkExceptions.Count);
        Assert.All(sinkExceptions, ex => Assert.Equal("user callback bug", ex.Message));
    }

    [Fact]
    public async Task BulkInsert_NoCallbackThrow_SinkIsNotInvoked()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        const int total = 300;
        var events = Enumerable.Range(0, total)
            .Select(i => new BulkEvent
            {
                Id = Guid.NewGuid(),
                EventTime = DateTime.UtcNow,
                EventType = "clean",
                Data = $"r{i}",
            })
            .ToList();

        var callbackCalls = 0;
        var sinkInvocations = 0;
        var result = await ctx.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = 100;
            opts.MaxDegreeOfParallelism = 1;
            opts.OnBatchCompleted = _ => Interlocked.Increment(ref callbackCalls);
            opts.OnCallbackException = _ => Interlocked.Increment(ref sinkInvocations);
        });

        Assert.Equal(total, result.RowsInserted);
        Assert.Equal(total / 100, result.BatchesExecuted);
        // Callback ran for every batch...
        Assert.Equal(total / 100, callbackCalls);
        // ...but the sink only fires on callback exceptions — none here.
        Assert.Equal(0, sinkInvocations);
    }

    private BulkTestDbContext Create()
    {
        var options = new DbContextOptionsBuilder<BulkTestDbContext>()
            .UseClickHouse(_container.GetConnectionString())
            .Options;
        return new BulkTestDbContext(options);
    }
}
