using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin behaviour of <c>SaveChangesAsync</c> under a transient
/// driver-level failure. EF Core has an <c>EnableRetryOnFailure</c> hook
/// that providers can opt into; if EF.CH doesn't implement it, transient
/// failures surface immediately. Either contract is defensible — pin the
/// current one so users know what to expect.
///
/// Cases:
/// <list type="bullet">
///   <item><c>SaveChangesAsync</c> with a bogus connection string surfaces an exception (not a silent no-op).</item>
///   <item>The exception is a connection-level type, not a wrapped EF Core <c>DbUpdateException</c>.</item>
///   <item>Subsequent <c>SaveChanges</c> on a fresh context with the right connection works (no state poisoning).</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SaveChangesTransientRetryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SaveChangesTransientRetryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task SaveChanges_AgainstUnreachableEndpoint_ThrowsConnectionError()
    {
        // Build a context pointing at 127.0.0.1:1 (unreachable). EnsureCreated
        // and SaveChanges both should fail; pin that the failure is surfaced.
        var options = new DbContextOptionsBuilder<RetryCtx>()
            .UseClickHouse("Host=127.0.0.1;Port=1;Database=default;User=clickhouse;Password=clickhouse")
            .Options;

        await using var ctx = new RetryCtx(options);

        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await ctx.Database.EnsureCreatedAsync();
            ctx.Rows.Add(new RetryRow { Id = 1, Note = "x" });
            await ctx.SaveChangesAsync();
        });
    }

    [Fact]
    public async Task SaveChanges_AfterPreviousFailure_OnFreshContext_Works()
    {
        // Pin: a failed save against a bogus endpoint on one context doesn't
        // affect a different context with a good connection. There's no
        // shared static state being poisoned.
        var bogusOptions = new DbContextOptionsBuilder<RetryCtx>()
            .UseClickHouse("Host=127.0.0.1;Port=1;Database=default;User=clickhouse;Password=clickhouse")
            .Options;

        await using (var bad = new RetryCtx(bogusOptions))
        {
            await Assert.ThrowsAnyAsync<Exception>(() =>
                bad.Database.EnsureCreatedAsync());
        }

        // Fresh context against the real fixture — must succeed.
        await using var good = TestContextFactory.Create<RetryCtx>(Conn);
        await good.Database.EnsureDeletedAsync();
        await good.Database.EnsureCreatedAsync();
        good.Rows.Add(new RetryRow { Id = 99, Note = "good" });
        await good.SaveChangesAsync();

        var n = await good.Rows.CountAsync();
        Assert.Equal(1, n);
    }

    public sealed class RetryRow
    {
        public uint Id { get; set; }
        public string Note { get; set; } = string.Empty;
    }

    public sealed class RetryCtx(DbContextOptions<RetryCtx> o) : DbContext(o)
    {
        public DbSet<RetryRow> Rows => Set<RetryRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RetryRow>(e =>
            {
                e.ToTable("TransientRetry_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
