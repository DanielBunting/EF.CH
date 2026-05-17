using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: round-trip edge values through INSERT and SELECT. Existing
/// type tests cover the typical cases (UInt32, Int64, DateTime) but not the
/// boundary values that historically expose type-mapping bugs:
/// <list type="bullet">
///   <item><c>UInt64.MaxValue</c> — must not silently cast to Int64 and overflow.</item>
///   <item><c>Int64.MinValue</c> / <c>Int64.MaxValue</c> — sign-bit boundary.</item>
///   <item><c>decimal</c> at full-precision boundary (Decimal128).</item>
///   <item><c>DateTime</c> extremes — 1900-01-01, 2299-12-31 (DateTime64 supported range).</item>
///   <item><c>double.NaN</c> / <c>double.PositiveInfinity</c> — special floats round-trip as <c>nan</c>/<c>inf</c>.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NumericTemporalBoundaryRoundTripTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NumericTemporalBoundaryRoundTripTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task UInt64MaxValue_RoundTrips_Exactly()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(ulong.MaxValue, row.U64);
    }

    [Fact]
    public async Task Int64MinAndMax_RoundTrip_Exactly()
    {
        await using var ctx = await SeededAsync();

        var min = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(long.MinValue, min.I64);

        var max = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal(long.MaxValue, max.I64);
    }

    [Fact]
    public async Task UInt64_ServerSide_DoesNotOverflowToInt64InWhereClause()
    {
        // Pin: WHERE U64 = ulong.MaxValue must return the seeded row. If the
        // translator emits the parameter as Int64, the comparison silently
        // becomes WHERE U64 = -1, returning no rows.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows.Where(r => r.U64 == ulong.MaxValue).ToListAsync();
        Assert.Single(rows);
        Assert.Equal(1u, rows[0].Id);
    }

    [Fact]
    public async Task DecimalAtFullPrecision_RoundTrips_WithoutDigitLoss()
    {
        // Decimal128 supports 38 significant digits. Pin a value at the edge
        // of System.Decimal's 28-29 digit range (the .NET-side max for the
        // CLR type), and assert it survives round-trip without truncation.
        await using var ctx = await SeededAsync();
        var row = await ctx.Rows.SingleAsync(r => r.Id == 4);

        Assert.Equal(79228162514264337593543950335m, row.Dec128);
    }

    [Fact]
    public async Task DateTimeExtremes_RoundTrip_PreserveBothEnds()
    {
        await using var ctx = await SeededAsync();

        var earlyRow = await ctx.Rows.SingleAsync(r => r.Id == 5);
        Assert.Equal(new DateTime(1900, 1, 1, 0, 0, 0, DateTimeKind.Utc), earlyRow.At);

        var lateRow = await ctx.Rows.SingleAsync(r => r.Id == 6);
        Assert.Equal(new DateTime(2199, 12, 31, 23, 59, 59, DateTimeKind.Utc), lateRow.At);
    }

    [Fact]
    public async Task SpecialDoubles_NaNAndInfinity_RoundTrip()
    {
        // ClickHouse encodes IEEE 754 special values as 'nan', 'inf', '-inf'.
        // Pin that both directions survive: insert NaN → read NaN; insert +Inf
        // → read +Inf. If a future change uses a numeric formatter that strips
        // non-finite values, this test fails.
        await using var ctx = await SeededAsync();

        var nan = await ctx.Rows.SingleAsync(r => r.Id == 7);
        Assert.True(double.IsNaN(nan.F64));

        var inf = await ctx.Rows.SingleAsync(r => r.Id == 8);
        Assert.True(double.IsPositiveInfinity(inf.F64));

        var negInf = await ctx.Rows.SingleAsync(r => r.Id == 9);
        Assert.True(double.IsNegativeInfinity(negInf.F64));
    }

    private async Task<BoundaryCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<BoundaryCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new BoundaryRow { Id = 1, U64 = ulong.MaxValue },
            new BoundaryRow { Id = 2, I64 = long.MinValue },
            new BoundaryRow { Id = 3, I64 = long.MaxValue },
            new BoundaryRow { Id = 4, Dec128 = 79228162514264337593543950335m },
            new BoundaryRow { Id = 5, At = new DateTime(1900, 1, 1, 0, 0, 0, DateTimeKind.Utc) },
            new BoundaryRow { Id = 6, At = new DateTime(2199, 12, 31, 23, 59, 59, DateTimeKind.Utc) },
            new BoundaryRow { Id = 7, F64 = double.NaN },
            new BoundaryRow { Id = 8, F64 = double.PositiveInfinity },
            new BoundaryRow { Id = 9, F64 = double.NegativeInfinity });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class BoundaryRow
    {
        public uint Id { get; set; }
        public ulong U64 { get; set; }
        public long I64 { get; set; }
        public decimal Dec128 { get; set; }
        public DateTime At { get; set; } = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        public double F64 { get; set; }
    }

    public sealed class BoundaryCtx(DbContextOptions<BoundaryCtx> o) : DbContext(o)
    {
        public DbSet<BoundaryRow> Rows => Set<BoundaryRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<BoundaryRow>(e =>
            {
                e.ToTable("NumericTemporalBoundary_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.U64).HasColumnType("UInt64");
                e.Property(x => x.I64).HasColumnType("Int64");
                e.Property(x => x.Dec128).HasColumnType("Decimal128(0)");
                e.Property(x => x.At).HasColumnType("DateTime64(3)");
                e.Property(x => x.F64).HasColumnType("Float64");
            });
    }
}
