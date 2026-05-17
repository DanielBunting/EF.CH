using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: sibling matrix to F20 (<c>AverageAsync</c> over
/// <c>Nullable(Int32)</c> throws) and F11 (scalar correlated subquery
/// <c>Count</c> returns NULL). The relevant translators live in
/// <c>ClickHouseAggregateMethodTranslator</c>:
/// <list type="bullet">
///   <item><c>TranslateAverage</c> at line 89 casts <c>int|long|short|byte</c> to
///     non-nullable <c>double</c> — exact F20 root cause. The cast is missing
///     for other nullable numeric types too (decimal, float, double, byte, short).</item>
///   <item><c>TranslateSum/Min/Max</c> use the <c>*OrNull</c> shape; pin that
///     they survive in scalar correlated subquery context where F11 shows
///     Count fails.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NullableAggregateTypeMatrixHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NullableAggregateTypeMatrixHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    private const string CorrelatedSetting = "allow_experimental_correlated_subqueries";

    [Fact]
    public async Task Average_OverNullableLong_HandlesNullsWithoutCastException()
    {
        // Sibling of F20: same translator branch at
        // ClickHouseAggregateMethodTranslator.cs:100-106 — long is in the
        // (int|long|short|byte) cast group.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.NullableLong);
        // Non-null values: 100, 200, 300 → avg 200.
        Assert.Equal(200.0, avg);
    }

    [Fact]
    public async Task Average_OverNullableShort_HandlesNullsWithoutCastException()
    {
        // Sibling of F20: short is in the same cast branch.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => (short?)r.NullableShort);
        // Non-null values: 10, 20, 30 → avg 20.
        Assert.Equal(20.0, avg);
    }

    [Fact]
    public async Task Average_OverNullableByte_HandlesNullsWithoutCastException()
    {
        // Sibling of F20: byte completes the int|long|short|byte cast group.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => (byte?)r.NullableByte);
        // Non-null values: 1, 2, 3 → avg 2.
        Assert.Equal(2.0, avg);
    }

    [Fact]
    public async Task Average_OverNullableDecimal_PreservesNullability()
    {
        // Decimal is NOT in the cast-to-double branch (TranslateAverage falls
        // through for decimal). Hypothesis: decimal? has its own fragility
        // because EF Core's nullable decimal path is different again.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.NullableDecimal);
        // Non-null values: 1.5, 2.5, 3.5 → avg 2.5.
        Assert.Equal(2.5m, avg);
    }

    [Fact]
    public async Task Average_OverNullableFloat_PreservesNullability()
    {
        // Single (float) is not in the int|long|short|byte branch either.
        // ClickHouse avgOrNull returns Nullable(Float64); EF should adapt to
        // float?, but the cast-shape could throw similarly to F20.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.NullableFloat);
        // Non-null values: 1.0f, 2.0f, 3.0f → avg 2.0f.
        Assert.Equal(2.0f, avg!.Value, 5);
    }

    [Fact]
    public async Task Average_OverNullableDouble_PreservesNullability()
    {
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.NullableDouble);
        // Non-null values: 1.0, 2.0, 3.0 → avg 2.0.
        Assert.Equal(2.0, avg!.Value);
    }

    [Fact]
    public async Task ScalarSubquery_Sum_OverChildTable_ReturnsZeroForEmptyChildSet()
    {
        // Sibling of F11 (Count in scalar correlated subquery returns NULL).
        // sumOrNull returns NULL for an empty group; EF should materialise it
        // as 0 for a non-nullable int? projection. If the same wrap that
        // breaks for Count (F11) is missing here, this throws on row 3/5.
        await using var ctx = await SeededAsync();

        var sums = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .OrderBy(u => u.Id)
            .Select(u => new
            {
                u.Id,
                OrderTotal = ctx.Orders.Where(o => o.UserId == u.Id).Sum(o => o.Amount),
            })
            .ToListAsync();

        // Order amounts: user1→{10,20}=30, user2→{50}=50, user3→0, user4→{40}=40, user5→0.
        Assert.Equal(5, sums.Count);
        Assert.Equal(30, sums[0].OrderTotal);
        Assert.Equal(50, sums[1].OrderTotal);
        Assert.Equal(0,  sums[2].OrderTotal);
        Assert.Equal(40, sums[3].OrderTotal);
        Assert.Equal(0,  sums[4].OrderTotal);
    }

    [Fact]
    public async Task ScalarSubquery_LongCount_OverChildTable_ReturnsLongZeroForEmpty()
    {
        // Sibling of F11: LongCount() is a distinct translator branch
        // (returns ulong wrapped to long). Empty group → NULL? bug.
        await using var ctx = await SeededAsync();

        var counts = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .OrderBy(u => u.Id)
            .Select(u => new
            {
                u.Id,
                N = ctx.Orders.LongCount(o => o.UserId == u.Id),
            })
            .ToListAsync();

        Assert.Equal(5, counts.Count);
        Assert.Equal(2L, counts[0].N);
        Assert.Equal(1L, counts[1].N);
        Assert.Equal(0L, counts[2].N);
        Assert.Equal(1L, counts[3].N);
        Assert.Equal(0L, counts[4].N);
    }

    [Fact]
    public async Task ScalarSubquery_Average_OverChildTable_OfNullableSelector_HandlesEmpty()
    {
        // Compound hypothesis: F11 (correlated NULL) + F20 (Average over
        // nullable) in the same query. If either bug is live, this throws.
        await using var ctx = await SeededAsync();

        var avgs = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .OrderBy(u => u.Id)
            .Select(u => new
            {
                u.Id,
                AvgAmount = (double?)ctx.Orders
                    .Where(o => o.UserId == u.Id)
                    .Average(o => (int?)o.Amount),
            })
            .ToListAsync();

        Assert.Equal(5, avgs.Count);
        Assert.Equal(15.0, avgs[0].AvgAmount); // (10+20)/2
        Assert.Equal(50.0, avgs[1].AvgAmount);
        // user3/user5 have no orders — avg over empty is NULL.
        Assert.Null(avgs[2].AvgAmount);
        Assert.Equal(40.0, avgs[3].AvgAmount);
        Assert.Null(avgs[4].AvgAmount);
    }

    private async Task<MatrixCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MatrixCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MatrixRow { Id = 1, NullableLong = 100,  NullableShort = 10, NullableByte = 1, NullableDecimal = 1.5m, NullableFloat = 1.0f, NullableDouble = 1.0 },
            new MatrixRow { Id = 2, NullableLong = null, NullableShort = null, NullableByte = null, NullableDecimal = null, NullableFloat = null, NullableDouble = null },
            new MatrixRow { Id = 3, NullableLong = 200,  NullableShort = 20, NullableByte = 2, NullableDecimal = 2.5m, NullableFloat = 2.0f, NullableDouble = 2.0 },
            new MatrixRow { Id = 4, NullableLong = 300,  NullableShort = 30, NullableByte = 3, NullableDecimal = 3.5m, NullableFloat = 3.0f, NullableDouble = 3.0 });
        ctx.Users.AddRange(
            new MatrixUser { Id = 1 },
            new MatrixUser { Id = 2 },
            new MatrixUser { Id = 3 },
            new MatrixUser { Id = 4 },
            new MatrixUser { Id = 5 });
        ctx.Orders.AddRange(
            new MatrixOrder { Id = 100, UserId = 1, Amount = 10 },
            new MatrixOrder { Id = 101, UserId = 1, Amount = 20 },
            new MatrixOrder { Id = 200, UserId = 2, Amount = 50 },
            new MatrixOrder { Id = 400, UserId = 4, Amount = 40 });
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
        public float? NullableFloat { get; set; }
        public double? NullableDouble { get; set; }
    }

    public sealed class MatrixUser
    {
        public uint Id { get; set; }
    }

    public sealed class MatrixOrder
    {
        public uint Id { get; set; }
        public uint UserId { get; set; }
        public int Amount { get; set; }
    }

    public sealed class MatrixCtx(DbContextOptions<MatrixCtx> o) : DbContext(o)
    {
        public DbSet<MatrixRow> Rows => Set<MatrixRow>();
        public DbSet<MatrixUser> Users => Set<MatrixUser>();
        public DbSet<MatrixOrder> Orders => Set<MatrixOrder>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<MatrixRow>(e =>
            {
                e.ToTable("NullableAggMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.NullableDecimal).HasColumnType("Nullable(Decimal(18, 4))");
            });
            mb.Entity<MatrixUser>(e =>
            {
                e.ToTable("NullableAggMatrix_Users");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<MatrixOrder>(e =>
            {
                e.ToTable("NullableAggMatrix_Orders");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
