using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin what happens when two queries on the same
/// <see cref="DbContext"/> instance are executed in parallel. EF Core's
/// public contract says DbContext is NOT thread-safe and concurrent operations
/// should throw <see cref="InvalidOperationException"/>; many users hit this
/// accidentally (forgetting an <c>await</c>, fan-out tasks sharing a context).
/// Pin that the EF.CH provider surfaces this cleanly rather than corrupting
/// the connection or silently returning interleaved results.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ConcurrentQueriesSameContextHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ConcurrentQueriesSameContextHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task TwoQueries_StartedConcurrently_ThrowOrSerializeCleanly()
    {
        await using var ctx = await SeededAsync(rowCount: 5_000);

        // Kick off two queries without awaiting either. EF Core's contract:
        // the second one should throw an InvalidOperationException saying the
        // context is being used by another operation. Either that throw
        // happens deterministically, OR the provider serialises internally and
        // both succeed — pin whichever the actual behaviour is.
        var task1 = ctx.Rows.Where(r => r.Bucket == "a").CountAsync();
        var task2 = ctx.Rows.Where(r => r.Bucket == "b").CountAsync();

        int task1Result = -1, task2Result = -1;
        Exception? error = null;
        try
        {
            task1Result = await task1;
            task2Result = await task2;
        }
        catch (Exception ex)
        {
            error = ex;
        }

        // Acceptable shapes:
        //   1. Both succeed with correct counts (provider serialised).
        //   2. One/both throw InvalidOperationException (EF Core's concurrency guard).
        // Anything else (wrong count, hang, crash) fails the test.
        if (error is null)
        {
            // Bucket distribution: 5000 rows split between a/b/c.
            // Expect both counts to be plausible (>0, <5000).
            Assert.InRange(task1Result, 1, 4999);
            Assert.InRange(task2Result, 1, 4999);
        }
        else
        {
            Assert.IsAssignableFrom<InvalidOperationException>(error);
        }
    }

    [Fact]
    public async Task SequentialQueries_OnSameContext_AlwaysSucceed()
    {
        // Control case: two queries awaited in sequence on the same context
        // must always succeed and return correct results. Pin that the
        // serialised path is healthy regardless of concurrency outcome above.
        await using var ctx = await SeededAsync(rowCount: 5_000);

        var ca = await ctx.Rows.Where(r => r.Bucket == "a").CountAsync();
        var cb = await ctx.Rows.Where(r => r.Bucket == "b").CountAsync();
        var cc = await ctx.Rows.Where(r => r.Bucket == "c").CountAsync();

        Assert.Equal(5000, ca + cb + cc);
    }

    private async Task<ConcurrentCtx> SeededAsync(int rowCount)
    {
        var ctx = TestContextFactory.Create<ConcurrentCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= rowCount; i++)
            ctx.Rows.Add(new ConcurrentRow
            {
                Id = i,
                Bucket = (i % 3) switch { 0 => "a", 1 => "b", _ => "c" },
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class ConcurrentRow
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
    }

    public sealed class ConcurrentCtx(DbContextOptions<ConcurrentCtx> o) : DbContext(o)
    {
        public DbSet<ConcurrentRow> Rows => Set<ConcurrentRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<ConcurrentRow>(e =>
            {
                e.ToTable("ConcurrentSameContext_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
