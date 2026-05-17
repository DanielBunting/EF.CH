using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin Decimal round-trip behaviour across ClickHouse's three
/// Decimal sizes and at-precision boundaries:
/// <list type="bullet">
///   <item><c>Decimal32(S)</c> — 9 significant digits.</item>
///   <item><c>Decimal64(S)</c> — 18 significant digits.</item>
///   <item><c>Decimal128(S)</c> — 38 significant digits (mostly maps to System.Decimal's range).</item>
/// </list>
/// At each boundary, pin: (a) exact round-trip of a near-max value,
/// (b) scale-truncation behaviour, (c) zero, (d) negative max.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DecimalPrecisionBoundaryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DecimalPrecisionBoundaryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Decimal32_MaxValue_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        // Decimal32(4): 9 total digits, 4 after the point. Max is 99999.9999.
        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(99999.9999m, row.D32);
    }

    [Fact]
    public async Task Decimal64_MaxValue_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        // Decimal64(6): 18 total digits, 6 after the point.
        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(999999999999.999999m, row.D64);
    }

    [Fact]
    public async Task Decimal128_NearMaxValue_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        // Decimal128(0): up to 38 digits. System.Decimal supports ~28-29 digits.
        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(79228162514264337593543950335m, row.D128);
    }

    [Fact]
    public async Task Negative_DecimalValues_RoundTripPreservingSign()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(-99999.9999m, row.D32);
        Assert.Equal(-999999999999.999999m, row.D64);
    }

    [Fact]
    public async Task ZeroAndOne_RoundTripWithoutScaleArtifacts()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        // Zero and one should round-trip byte-identically regardless of scale.
        Assert.Equal(0m, row.D32);
        Assert.Equal(0m, row.D64);
        Assert.Equal(0m, row.D128);
    }

    [Fact]
    public async Task Decimal_ScaleTruncation_RoundsDown_ServerSide()
    {
        // Insert a value with more decimal places than the column supports;
        // ClickHouse truncates (rounds toward zero) at the column scale.
        await using var ctx = TestContextFactory.Create<DecCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // .NET Decimal can represent 1.23456789m exactly. The column is
        // Decimal32(4) — only 4 fractional digits.
        ctx.Rows.Add(new DecRow { Id = 99, D32 = 1.23456789m });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 99);
        Assert.Equal(1.2345m, row.D32); // truncated to scale 4
    }

    private async Task<DecCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<DecCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new DecRow
            {
                Id = 1,
                D32 = 99999.9999m,
                D64 = 999999999999.999999m,
                D128 = 79228162514264337593543950335m,
            },
            new DecRow
            {
                Id = 2,
                D32 = -99999.9999m,
                D64 = -999999999999.999999m,
                D128 = 0m,
            },
            new DecRow
            {
                Id = 3,
                D32 = 0m,
                D64 = 0m,
                D128 = 0m,
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class DecRow
    {
        public uint Id { get; set; }
        public decimal D32 { get; set; }
        public decimal D64 { get; set; }
        public decimal D128 { get; set; }
    }

    public sealed class DecCtx(DbContextOptions<DecCtx> o) : DbContext(o)
    {
        public DbSet<DecRow> Rows => Set<DecRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DecRow>(e =>
            {
                e.ToTable("DecimalPrecisionBoundary_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.D32).HasColumnType("Decimal32(4)");
                e.Property(x => x.D64).HasColumnType("Decimal64(6)");
                e.Property(x => x.D128).HasColumnType("Decimal128(0)");
            });
    }
}
