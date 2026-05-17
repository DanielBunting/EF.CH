using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <see cref="DateTimeOffset"/> round-trip across various
/// offsets. ClickHouse has no native timezone-aware datetime type;
/// <c>DateTimeOffset</c> typically maps to <c>DateTime</c> stored as UTC
/// (offset discarded), or to a string. Pin the actual behaviour so users
/// know whether their offset survives the round-trip.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DateTimeOffsetHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DateTimeOffsetHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task UtcDateTimeOffset_RoundTripsAsUtc()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        // The instant should match — exact offset preservation depends on the
        // chosen storage type; the absolute moment in time must be preserved.
        Assert.Equal(
            new DateTimeOffset(2026, 5, 13, 12, 0, 0, TimeSpan.Zero).UtcDateTime,
            row.At.UtcDateTime);
    }

    [Fact]
    public async Task PositiveOffsetDateTimeOffset_PreservesInstant()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        // 2026-05-13 14:00:00 +02:00 = 2026-05-13 12:00:00 UTC.
        Assert.Equal(
            new DateTimeOffset(2026, 5, 13, 14, 0, 0, TimeSpan.FromHours(2)).UtcDateTime,
            row.At.UtcDateTime);
    }

    [Fact]
    public async Task NegativeOffsetDateTimeOffset_PreservesInstant()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        // 2026-05-13 07:00:00 -05:00 = 2026-05-13 12:00:00 UTC.
        Assert.Equal(
            new DateTimeOffset(2026, 5, 13, 7, 0, 0, TimeSpan.FromHours(-5)).UtcDateTime,
            row.At.UtcDateTime);
    }

    [Fact]
    public async Task DateTimeOffset_WhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        // All three rows share the same UTC instant; WHERE on the offset value
        // should match them all when filtering by the equivalent UTC.
        var matched = await ctx.Rows
            .Where(r => r.At >= new DateTimeOffset(2026, 5, 13, 11, 30, 0, TimeSpan.Zero))
            .CountAsync();
        Assert.Equal(3, matched);
    }

    private async Task<DtoCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<DtoCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new DtoRow { Id = 1, At = new DateTimeOffset(2026, 5, 13, 12, 0, 0, TimeSpan.Zero) },
            new DtoRow { Id = 2, At = new DateTimeOffset(2026, 5, 13, 14, 0, 0, TimeSpan.FromHours(2)) },
            new DtoRow { Id = 3, At = new DateTimeOffset(2026, 5, 13, 7,  0, 0, TimeSpan.FromHours(-5)) });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class DtoRow
    {
        public uint Id { get; set; }
        public DateTimeOffset At { get; set; }
    }

    public sealed class DtoCtx(DbContextOptions<DtoCtx> o) : DbContext(o)
    {
        public DbSet<DtoRow> Rows => Set<DtoRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DtoRow>(e =>
            {
                e.ToTable("DateTimeOffset_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
