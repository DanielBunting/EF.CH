using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin DateTime arithmetic semantics across edge boundaries where
/// .NET and ClickHouse can disagree quietly: leap-day rollover, month-end
/// clamping, DateTime64 fractional precision, year-boundary, and the
/// 2299-12-31 upper edge of <c>DateTime64</c>.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DateTimeArithmeticHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DateTimeArithmeticHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task AddYears_FromLeapDay_ToNonLeapYear_ClampsServerSide()
    {
        await using var ctx = await SeededAsync();

        // Row 1 holds 2024-02-29. AddYears(1) on .NET yields 2025-02-28 (clamp);
        // ClickHouse addYears() also clamps. Pin that both sides agree.
        var result = await ctx.Rows
            .Where(r => r.Id == 1)
            .Select(r => r.At.AddYears(1))
            .SingleAsync();

        Assert.Equal(new DateTime(2025, 2, 28, 12, 0, 0, DateTimeKind.Utc), result);
    }

    [Fact]
    public async Task AddMonths_FromJan31_ToShortMonth_ClampsServerSide()
    {
        await using var ctx = await SeededAsync();

        // Row 2 holds 2024-01-31. AddMonths(1) clamps to Feb 29 (leap year).
        var result = await ctx.Rows
            .Where(r => r.Id == 2)
            .Select(r => r.At.AddMonths(1))
            .SingleAsync();

        Assert.Equal(new DateTime(2024, 2, 29, 8, 30, 0, DateTimeKind.Utc), result);
    }

    [Fact]
    public async Task AddDays_AcrossYearBoundary_RollsToNextYear()
    {
        await using var ctx = await SeededAsync();

        // Row 3 holds 2024-12-31 23:00:00. AddDays(1) → 2025-01-01 23:00:00.
        var result = await ctx.Rows
            .Where(r => r.Id == 3)
            .Select(r => r.At.AddDays(1))
            .SingleAsync();

        Assert.Equal(new DateTime(2025, 1, 1, 23, 0, 0, DateTimeKind.Utc), result);
    }

    [Fact]
    public async Task AddHours_AcrossUtcDayBoundary_AdvancesDay()
    {
        await using var ctx = await SeededAsync();

        // Row 4: 2024-06-15 23:00:00. AddHours(2) → 2024-06-16 01:00:00.
        var result = await ctx.Rows
            .Where(r => r.Id == 4)
            .Select(r => r.At.AddHours(2))
            .SingleAsync();

        Assert.Equal(new DateTime(2024, 6, 16, 1, 0, 0, DateTimeKind.Utc), result);
    }

    [Fact]
    public async Task DateTime64_MillisecondPrecision_PreservedRoundTrip()
    {
        // Pin: DateTime64(3) preserves milliseconds end-to-end through INSERT
        // and SELECT — sub-second precision is the entire point of DateTime64.
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 5);
        Assert.Equal(new DateTime(2024, 6, 15, 12, 0, 0, 123, DateTimeKind.Utc), row.At);
    }

    [Fact]
    public async Task DateTime64_AddMilliseconds_PreservesFractionalPrecision()
    {
        // The translator's addMilliseconds mapping must survive the millisecond
        // payload — a regression that emits addSeconds(arg / 1000) would lose
        // sub-second precision silently.
        await using var ctx = await SeededAsync();

        var result = await ctx.Rows
            .Where(r => r.Id == 5)
            .Select(r => r.At.AddMilliseconds(500))
            .SingleAsync();

        Assert.Equal(new DateTime(2024, 6, 15, 12, 0, 0, 623, DateTimeKind.Utc), result);
    }

    [Fact]
    public async Task AddDays_AtUpperDateTime64Bound_StaysWithinSupportedRange()
    {
        // Row 6 holds 2298-12-31 (just inside DateTime64's max supported year).
        // AddDays(1) takes us to 2299-01-01, still inside the range. Pin that
        // CH doesn't silently wrap or saturate.
        await using var ctx = await SeededAsync();

        var result = await ctx.Rows
            .Where(r => r.Id == 6)
            .Select(r => r.At.AddDays(1))
            .SingleAsync();

        Assert.Equal(new DateTime(2299, 1, 1, 12, 0, 0, DateTimeKind.Utc), result);
    }

    private async Task<ArithCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<ArithCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new ArithRow { Id = 1, At = new DateTime(2024, 2, 29, 12, 0, 0, DateTimeKind.Utc) },
            new ArithRow { Id = 2, At = new DateTime(2024, 1, 31, 8, 30, 0, DateTimeKind.Utc) },
            new ArithRow { Id = 3, At = new DateTime(2024, 12, 31, 23, 0, 0, DateTimeKind.Utc) },
            new ArithRow { Id = 4, At = new DateTime(2024, 6, 15, 23, 0, 0, DateTimeKind.Utc) },
            new ArithRow { Id = 5, At = new DateTime(2024, 6, 15, 12, 0, 0, 123, DateTimeKind.Utc) },
            new ArithRow { Id = 6, At = new DateTime(2298, 12, 31, 12, 0, 0, DateTimeKind.Utc) });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class ArithRow
    {
        public uint Id { get; set; }
        public DateTime At { get; set; }
    }

    public sealed class ArithCtx(DbContextOptions<ArithCtx> o) : DbContext(o)
    {
        public DbSet<ArithRow> Rows => Set<ArithRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<ArithRow>(e =>
            {
                e.ToTable("DateTimeArithHardening_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.At).HasColumnType("DateTime64(3, 'UTC')");
            });
    }
}
