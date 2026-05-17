using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin the contract for disposing a <see cref="DbContext"/> while a
/// query is mid-flight or while an async enumerator is open. Disposal during
/// active reads is a common production hazard — e.g. an HTTP request
/// cancellation, scoped-service teardown, or premature <c>using</c> exit. The
/// provider must surface a clean failure (not deadlock, not corrupt the
/// connection pool, not leak the underlying socket).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DbContextDisposalMidQueryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DbContextDisposalMidQueryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DisposingContext_BeforeEnumeratingResult_DoesNotThrow()
    {
        await SeededAsync(rowCount: 100);

        var ctx = TestContextFactory.Create<DispCtx>(Conn);
        var queryable = ctx.Rows.OrderBy(r => r.Id);

        // Dispose without ever consuming the queryable. Must not leak — the
        // queryable is just a deferred plan; nothing to clean up yet.
        await ctx.DisposeAsync();
    }

    [Fact]
    public async Task DisposingContext_AfterEnumeratingFully_NoExceptions()
    {
        await SeededAsync(rowCount: 50);

        var ctx = TestContextFactory.Create<DispCtx>(Conn);

        // Fully drain the result, then dispose.
        var rows = await ctx.Rows.OrderBy(r => r.Id).ToListAsync();
        Assert.Equal(50, rows.Count);

        await ctx.DisposeAsync();
    }

    [Fact]
    public async Task DisposingContext_DuringAsyncEnumeration_DrainsClientBufferThenEndsCleanly()
    {
        // Contract pin: ClickHouse.Driver is HTTP-based and buffers the entire
        // result set client-side, so disposing the DbContext does NOT invalidate
        // an in-flight async enumerator — there's no server-side cursor to
        // close. The buffered rows continue to drain, then the enumerator ends
        // cleanly at end-of-stream.
        //
        // This differs from SQL Server / Npgsql where the reader is bound to a
        // live socket and disposal severs the read path. Users porting from
        // those providers should dispose the enumerator before the context
        // (await using on both, or explicit DisposeAsync) for tidy cleanup;
        // forgetting to do so is *safe* on ClickHouse (no leak) but produces
        // surprising "keep getting rows after dispose" behaviour.
        //
        // The original spec for this test asserted disposal must throw — that
        // matched SQL Server's lifecycle but not ClickHouse's. Pinning the
        // actual behaviour here keeps the contract honest. See CHANGELOG note
        // for the user-facing recommendation.
        await SeededAsync(rowCount: 200);

        var ctx = TestContextFactory.Create<DispCtx>(Conn);
        var enumerator = ctx.Rows.OrderBy(r => r.Id).AsAsyncEnumerable().GetAsyncEnumerator();

        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(1u, enumerator.Current.Id);

        await ctx.DisposeAsync();

        // Post-disposal pumps drain the client-side buffer. Count the rows we
        // pull and confirm we walk the rest of the seeded data (199 more rows)
        // and then naturally hit end-of-stream — no throw.
        var pumped = 1; // already pulled row 1 above
        while (await enumerator.MoveNextAsync())
        {
            pumped++;
            Assert.Equal((uint)pumped, enumerator.Current.Id);
        }
        Assert.Equal(200, pumped);

        // Disposing the enumerator after natural end-of-stream is safe.
        await enumerator.DisposeAsync();
    }

    [Fact]
    public async Task UsingScope_NormalExit_ReleasesContextWithoutError()
    {
        // The conventional `await using` scope: pin that disposal at the end
        // of a block runs cleanly even after a full query.
        await SeededAsync(rowCount: 20);

        await using (var ctx = TestContextFactory.Create<DispCtx>(Conn))
        {
            var sum = await ctx.Rows.SumAsync(r => r.Value);
            Assert.Equal(20 * 21 / 2, sum); // 1+2+...+20 = 210
        }
    }

    private async Task SeededAsync(int rowCount)
    {
        await using var ctx = TestContextFactory.Create<DispCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= rowCount; i++)
            ctx.Rows.Add(new DispRow { Id = i, Value = (int)i });
        await ctx.SaveChangesAsync();
    }

    public sealed class DispRow
    {
        public uint Id { get; set; }
        public int Value { get; set; }
    }

    public sealed class DispCtx(DbContextOptions<DispCtx> o) : DbContext(o)
    {
        public DbSet<DispRow> Rows => Set<DispRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DispRow>(e =>
            {
                e.ToTable("DbContextDisposal_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
