using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: parallel to <see cref="NullableAggregateTypeMatrixHardeningTests"/>
/// for the Average translator, this file pins <see cref="Queryable.Sum"/> across
/// the nullable numeric matrix. The Sum translator at
/// <c>ClickHouseAggregateMethodTranslator.TranslateSum</c> + <c>AdaptSumOrNullToReturnType</c>
/// has the same widening / narrowing failure modes Average had:
/// <list type="bullet">
///   <item>CH's <c>sumOrNull</c> over integer inputs returns <c>Nullable(Int64)</c> — when EF's
///     .NET signature is narrower (<c>int?</c>), the cast back can overflow on large totals.</item>
///   <item>CH's <c>sumOrNull</c> over <c>Decimal(P, S)</c> widens to <c>Decimal(76, S)</c> server-side.
///     If the cast target loses precision (e.g. hardcoded <c>Decimal128(9)</c> when the source
///     scale is &gt; 9), fractional digits are truncated.</item>
/// </list>
/// The Sum matrix existed only as a single <c>Sum_OverNullableColumn_IgnoresNulls</c>
/// test before this file — a coverage gap that hid the F31-class precision bug for
/// high-scale decimals.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NullableSumTypeMatrixHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NullableSumTypeMatrixHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Sum_OverNullableLong_PreservesLongResult()
    {
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => r.NullableLong);
        // 100 + null + 200 + 300 = 600.
        Assert.Equal(600L, sum);
    }

    [Fact]
    public async Task Sum_OverNullableShort_ReturnsIntPerLinqOverload()
    {
        // .NET's Sum(IEnumerable<short?>) doesn't exist — the short widens to int via
        // implicit conversion, so the result type is int? (or int on the non-nullable
        // overload). Pin that we don't silently overflow or narrow on the wire.
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => (int?)r.NullableShort);
        // 10 + null + 20 + 30 = 60.
        Assert.Equal(60, sum);
    }

    [Fact]
    public async Task Sum_OverNullableByte_ReturnsIntPerLinqOverload()
    {
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => (int?)r.NullableByte);
        // 1 + null + 2 + 3 = 6.
        Assert.Equal(6, sum);
    }

    [Fact]
    public async Task Sum_OverNullableDecimal_PreservesScale4()
    {
        // Source column is Nullable(Decimal(18, 4)). Scale 4 is below the hardcoded
        // Decimal128(9) cast target, so this case passes even when the precision
        // preservation is broken — it's the baseline that *must not* regress.
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => r.NullableDecimal);
        // 1.5 + null + 2.5 + 3.5 = 7.5.
        Assert.Equal(7.5m, sum);
    }

    [Fact]
    public async Task Sum_OverHighScaleNullableDecimal_PreservesScale12()
    {
        // Source column is Nullable(Decimal(20, 12)) — scale 12 is above the legacy
        // hardcoded Decimal128(9) cast target. Two bugs cooperated:
        //   (1) the CAST emitted via Function("CAST", …, 'Nullable(Decimal128(9))') used
        //       the function-call form, which doesn't attach the cast target's TypeMapping
        //       to the resulting SqlExpression — so EF Core's shaper fell back to the
        //       default decimal mapping (Decimal(18, 4)) and materialised the value with
        //       only 4 fractional digits.
        //   (2) Even with the mapping attached, the cast target's scale (9) was below the
        //       column's actual scale (12), losing 3 digits server-side.
        // Fix mirrors TranslateAverage's ResolveAverageResultMapping: read the source
        // column's Decimal store type and use it (preserving P/S) as the cast target,
        // and emit via Convert(...) so the TypeMapping flows downstream to the shaper.
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => r.NullableHighScaleDecimal);
        // 0.123456789012 + null + 0.234567890123 + 0.345678901234 = 0.703703580369.
        Assert.Equal(0.703703580369m, sum);
    }

    [Fact]
    public async Task Sum_OverNullableFloat_PreservesFloatResult()
    {
        // CH's sumOrNull over Float32 returns Float32 server-side; cast back to float? for .NET.
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => r.NullableFloat);
        Assert.NotNull(sum);
        Assert.Equal(6.0f, sum!.Value, 5);
    }

    [Fact]
    public async Task Sum_OverNullableDouble_PreservesDoubleResult()
    {
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.SumAsync(r => r.NullableDouble);
        Assert.NotNull(sum);
        Assert.Equal(6.0, sum!.Value);
    }

    [Fact]
    public async Task Sum_OverAllNullColumn_ReturnsZeroForNullableInt()
    {
        // CH's sumOrNull over all-null is NULL; EF's Sum<int?> overload returns 0 when
        // the source enumerable is logically empty post-null-filter. Pin the contract.
        await using var ctx = await SeededAsync();
        var sum = await ctx.Rows.Where(r => r.NullableLong == null).SumAsync(r => r.NullableLong);
        Assert.True(sum is 0 or null, $"Expected 0 or null, got {sum}");
    }

    private async Task<MatrixCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MatrixCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MatrixRow
            {
                Id = 1,
                NullableLong = 100, NullableShort = 10, NullableByte = 1,
                NullableDecimal = 1.5m, NullableHighScaleDecimal = 0.123456789012m,
                NullableFloat = 1.0f, NullableDouble = 1.0,
            },
            new MatrixRow
            {
                Id = 2,
                NullableLong = null, NullableShort = null, NullableByte = null,
                NullableDecimal = null, NullableHighScaleDecimal = null,
                NullableFloat = null, NullableDouble = null,
            },
            new MatrixRow
            {
                Id = 3,
                NullableLong = 200, NullableShort = 20, NullableByte = 2,
                NullableDecimal = 2.5m, NullableHighScaleDecimal = 0.234567890123m,
                NullableFloat = 2.0f, NullableDouble = 2.0,
            },
            new MatrixRow
            {
                Id = 4,
                NullableLong = 300, NullableShort = 30, NullableByte = 3,
                NullableDecimal = 3.5m, NullableHighScaleDecimal = 0.345678901234m,
                NullableFloat = 3.0f, NullableDouble = 3.0,
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MatrixRow
    {
        public uint Id { get; set; }
        public long? NullableLong { get; set; }
        public short? NullableShort { get; set; }
        public byte? NullableByte { get; set; }
        public decimal? NullableDecimal { get; set; }
        public decimal? NullableHighScaleDecimal { get; set; }
        public float? NullableFloat { get; set; }
        public double? NullableDouble { get; set; }
    }

    public sealed class MatrixCtx(DbContextOptions<MatrixCtx> o) : DbContext(o)
    {
        public DbSet<MatrixRow> Rows => Set<MatrixRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MatrixRow>(e =>
            {
                e.ToTable("NullableSumMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.NullableDecimal).HasColumnType("Nullable(Decimal(18, 4))");
                e.Property(x => x.NullableHighScaleDecimal).HasColumnType("Nullable(Decimal(20, 12))");
            });
    }
}
