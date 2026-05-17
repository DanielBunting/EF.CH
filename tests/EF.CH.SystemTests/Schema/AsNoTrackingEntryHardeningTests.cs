using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin <c>AsNoTracking</c> behaviour against the change tracker.
/// An entity loaded via <c>AsNoTracking</c> is intentionally not tracked, so
/// <c>ctx.Entry(entity).State</c> should be <c>Detached</c>. The provider must
/// not silently start tracking these (which would defeat the purpose) or
/// throw a confusing exception.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class AsNoTrackingEntryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public AsNoTrackingEntryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task AsNoTracking_ReturnedEntity_HasDetachedState()
    {
        await using var ctx = await SeededAsync();

        var entity = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        var state = ctx.Entry(entity).State;

        Assert.Equal(EntityState.Detached, state);
    }

    [Fact]
    public async Task TrackedQuery_ReturnsEntityInUnchangedState()
    {
        // Control: a tracked query returns an entity in Unchanged state.
        await using var ctx = await SeededAsync();

        var entity = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(EntityState.Unchanged, ctx.Entry(entity).State);
    }

    [Fact]
    public async Task AsNoTracking_AttachManually_TransitionsToUnchanged()
    {
        // Pin: a no-tracking entity can still be attached manually. State
        // transitions cleanly.
        await using var ctx = await SeededAsync();

        var entity = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        ctx.Attach(entity);
        Assert.Equal(EntityState.Unchanged, ctx.Entry(entity).State);
    }

    [Fact]
    public async Task TrackedDuplicate_AfterNoTrackingFetch_DoesNotClash()
    {
        // No-tracking fetch followed by a tracked fetch of the same row must
        // not throw — the two instances are independent. Pin that the second
        // tracked fetch isn't blocked by the no-tracking ghost.
        await using var ctx = await SeededAsync();

        var noTrack = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        var tracked = await ctx.Rows.SingleAsync(r => r.Id == 1);

        Assert.NotSame(noTrack, tracked);
        Assert.Equal(EntityState.Detached, ctx.Entry(noTrack).State);
        Assert.Equal(EntityState.Unchanged, ctx.Entry(tracked).State);
    }

    private async Task<NtCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<NtCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new NtRow { Id = 1, Name = "one" },
            new NtRow { Id = 2, Name = "two" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class NtRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class NtCtx(DbContextOptions<NtCtx> o) : DbContext(o)
    {
        public DbSet<NtRow> Rows => Set<NtRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<NtRow>(e =>
            {
                e.ToTable("AsNoTracking_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
