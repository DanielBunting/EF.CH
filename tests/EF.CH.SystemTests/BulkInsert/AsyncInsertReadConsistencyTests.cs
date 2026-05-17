using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.BulkInsert;

/// <summary>
/// Hardening: pin the read-after-write contract of <c>BulkInsertAsync</c>
/// with the <c>async_insert</c> setting on. The existing
/// <c>AsyncInsertOptionsTests</c> covers fluent-builder option emission; this
/// file covers the runtime behaviour:
/// <list type="bullet">
///   <item>Without <c>WaitForCompletion</c>, an async insert is buffered server-side.
///         A read immediately after the insert returns the result of the
///         <i>complete</i> insert (not zero rows) because EF.CH waits implicitly,
///         OR the rows may be invisible until the buffer flushes.</item>
///   <item>With <c>WaitForCompletion</c>, the read is guaranteed to see every inserted
///         row by the time <c>BulkInsertAsync</c> returns.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class AsyncInsertReadConsistencyTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public AsyncInsertReadConsistencyTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task AsyncInsert_WithWaitForCompletion_ReadSeesAllRowsImmediately()
    {
        await using var ctx = TestContextFactory.Create<AsyncCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var events = Enumerable.Range(0, 500).Select(i => new AsyncEvent
        {
            Id = (uint)(i + 1),
            EventType = "wait",
            Data = $"r{i}",
        }).ToList();

        var result = await ctx.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = 250;
            opts.WithAsyncInsert();
            opts.WaitForCompletion();
        });

        Assert.Equal(500, result.RowsInserted);

        // With wait_for_async_insert = 1 the read must immediately see all rows
        // — pin no flush delay required.
        var count = await ctx.Events.Where(e => e.EventType == "wait").LongCountAsync();
        Assert.Equal(500L, count);
    }

    [Fact]
    public async Task AsyncInsert_WithoutWait_ResultRowsInsertedMatchesEnumeration()
    {
        // Pin: even with fire-and-forget async insert, the result.RowsInserted
        // reflects the count of rows sent (not actual server-side persisted
        // rows). The server-side count may lag. This is the documented
        // contract — surface a future change that "fixes" RowsInserted to
        // reflect post-flush state.
        await using var ctx = TestContextFactory.Create<AsyncCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var events = Enumerable.Range(0, 300).Select(i => new AsyncEvent
        {
            Id = (uint)(i + 1),
            EventType = "nowait",
            Data = $"r{i}",
        }).ToList();

        var result = await ctx.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = 100;
            opts.WithAsyncInsert();
            // No WaitForCompletion — fire-and-forget.
        });

        // The reported count reflects what was *sent*, not what's queryable yet.
        Assert.Equal(300, result.RowsInserted);

        // Eventually the rows do land. Allow a generous window — async insert
        // buffer flush is typically <1s on a single node but can spike under
        // load. If this never resolves the test will time out, which is the
        // correct signal.
        var deadline = DateTime.UtcNow.AddSeconds(10);
        long observed = 0;
        while (DateTime.UtcNow < deadline)
        {
            observed = await ctx.Events.Where(e => e.EventType == "nowait").LongCountAsync();
            if (observed == 300) return;
            await Task.Delay(200);
        }
        Assert.Fail($"async_insert buffer never flushed all 300 rows within 10s; observed {observed}");
    }

    [Fact]
    public async Task AsyncInsert_WithCustomSetting_StackedWithWait_BothApplied()
    {
        // Pin that adding an extra custom setting alongside WithAsyncInsert /
        // WaitForCompletion does not clobber the async-insert flags.
        await using var ctx = TestContextFactory.Create<AsyncCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var events = Enumerable.Range(0, 100).Select(i => new AsyncEvent
        {
            Id = (uint)(i + 1),
            EventType = "mixed",
            Data = $"r{i}",
        }).ToList();

        var result = await ctx.BulkInsertAsync(events, opts =>
        {
            opts.BatchSize = 100;
            opts.WithAsyncInsert();
            opts.WaitForCompletion();
            opts.WithSetting("max_insert_threads", 2);
        });

        Assert.Equal(100, result.RowsInserted);
        var count = await ctx.Events.Where(e => e.EventType == "mixed").LongCountAsync();
        Assert.Equal(100L, count);
    }

    public sealed class AsyncEvent
    {
        public uint Id { get; set; }
        public string EventType { get; set; } = string.Empty;
        public string Data { get; set; } = string.Empty;
    }

    public sealed class AsyncCtx(DbContextOptions<AsyncCtx> o) : DbContext(o)
    {
        public DbSet<AsyncEvent> Events => Set<AsyncEvent>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<AsyncEvent>(e =>
            {
                e.ToTable("AsyncInsertReadConsistency_Events");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
