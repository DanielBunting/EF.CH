using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <see cref="TimeSpan"/> mapping. ClickHouse has no native
/// interval type for storage; <c>TimeSpan</c> typically maps to <c>Int64</c>
/// (ticks or nanoseconds) or a string. Pin whatever the current
/// implementation does so a future change is detected.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class TimeSpanHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public TimeSpanHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task TimeSpan_OneMinute_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(TimeSpan.FromMinutes(1), row.Duration);
    }

    [Fact]
    public async Task TimeSpan_Zero_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(TimeSpan.Zero, row.Duration);
    }

    [Fact]
    public async Task TimeSpan_Negative_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal(TimeSpan.FromHours(-3.5), row.Duration);
    }

    [Fact]
    public async Task TimeSpan_OneTick_RoundTripsExactly()
    {
        // Pin precision floor. One tick = 100 nanoseconds in .NET. Whether
        // ClickHouse stores at that resolution depends on the chosen
        // representation — pin what actually round-trips.
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 4);
        Assert.Equal(TimeSpan.FromTicks(1), row.Duration);
    }

    private async Task<TsCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<TsCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new TsRow { Id = 1, Duration = TimeSpan.FromMinutes(1) },
            new TsRow { Id = 2, Duration = TimeSpan.Zero },
            new TsRow { Id = 3, Duration = TimeSpan.FromHours(-3.5) },
            new TsRow { Id = 4, Duration = TimeSpan.FromTicks(1) });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class TsRow
    {
        public uint Id { get; set; }
        public TimeSpan Duration { get; set; }
    }

    public sealed class TsCtx(DbContextOptions<TsCtx> o) : DbContext(o)
    {
        public DbSet<TsRow> Rows => Set<TsRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TsRow>(e =>
            {
                e.ToTable("TimeSpan_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
