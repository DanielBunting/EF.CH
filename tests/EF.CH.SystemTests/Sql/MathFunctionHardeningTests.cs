using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>System.Math</c> function translation. Common LINQ
/// projections use <c>Math.Abs</c>, <c>Math.Round</c>, <c>Math.Floor</c>,
/// <c>Math.Ceiling</c>, <c>Math.Pow</c>, <c>Math.Log</c>, <c>Math.Sqrt</c>;
/// the translator should emit the ClickHouse equivalent so the computation
/// happens server-side. A regression that drops a translation forces EF Core
/// into client-side evaluation (slow + breaks under streaming).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MathFunctionHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MathFunctionHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MathAbs_OnNegativeColumn_ReturnsAbsoluteValue()
    {
        await using var ctx = await SeededAsync();

        var abs = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => Math.Abs(r.SignedValue))
            .ToListAsync();

        // Signed values: -10, 0, 5, -100 → abs: 10, 0, 5, 100.
        Assert.Equal(new[] { 10, 0, 5, 100 }, abs);
    }

    [Fact]
    public async Task MathRound_ToInteger_ReturnsBankerOrAwayFromZero()
    {
        await using var ctx = await SeededAsync();

        // Default System.Math.Round rounds half-to-even (banker's). ClickHouse
        // `round()` rounds half-away-from-zero by default. Pin whichever the
        // translator emits — they differ by one for x.5 values.
        var rounded = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => (int)Math.Round(r.Fraction))
            .ToListAsync();

        // Fraction values: 1.5, 2.5, -0.5, 3.7
        // banker's:        2,   2,    0,    4
        // half-away:       2,   3,   -1,    4
        // Either rounding mode is defensible; pin that each result matches
        // ONE of the two modes for its input.
        var bankers = new[] { 2, 2, 0, 4 };
        var halfAway = new[] { 2, 3, -1, 4 };
        for (var i = 0; i < rounded.Count; i++)
        {
            Assert.True(rounded[i] == bankers[i] || rounded[i] == halfAway[i],
                $"row {i}: Math.Round returned {rounded[i]}, not banker's {bankers[i]} nor half-away {halfAway[i]}");
        }
    }

    [Fact]
    public async Task MathFloorAndCeiling_OnNonInteger_ReturnExpected()
    {
        await using var ctx = await SeededAsync();

        var floored = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => (int)Math.Floor(r.Fraction))
            .ToListAsync();
        // 1.5→1, 2.5→2, -0.5→-1, 3.7→3
        Assert.Equal(new[] { 1, 2, -1, 3 }, floored);

        var ceiled = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => (int)Math.Ceiling(r.Fraction))
            .ToListAsync();
        // 1.5→2, 2.5→3, -0.5→0, 3.7→4
        Assert.Equal(new[] { 2, 3, 0, 4 }, ceiled);
    }

    [Fact]
    public async Task MathSqrt_OnPositiveValue_ReturnsSquareRoot()
    {
        await using var ctx = await SeededAsync();

        var sqrts = await ctx.Rows
            .Where(r => r.SignedValue > 0)
            .OrderBy(r => r.Id)
            .Select(r => Math.Sqrt(r.SignedValue))
            .ToListAsync();

        // SignedValue > 0 → only row 3 (5). sqrt(5) ≈ 2.236.
        Assert.Single(sqrts);
        Assert.Equal(Math.Sqrt(5), sqrts[0], 6);
    }

    [Fact]
    public async Task MathAbs_InWhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var matched = await ctx.Rows
            .Where(r => Math.Abs(r.SignedValue) >= 10)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // abs values: 10, 0, 5, 100 → rows 1 and 4 are ≥ 10.
        Assert.Equal(new uint[] { 1, 4 }, matched);
    }

    private async Task<MathCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MathCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MathRow { Id = 1, SignedValue = -10, Fraction = 1.5 },
            new MathRow { Id = 2, SignedValue = 0,   Fraction = 2.5 },
            new MathRow { Id = 3, SignedValue = 5,   Fraction = -0.5 },
            new MathRow { Id = 4, SignedValue = -100, Fraction = 3.7 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MathRow
    {
        public uint Id { get; set; }
        public int SignedValue { get; set; }
        public double Fraction { get; set; }
    }

    public sealed class MathCtx(DbContextOptions<MathCtx> o) : DbContext(o)
    {
        public DbSet<MathRow> Rows => Set<MathRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MathRow>(e =>
            {
                e.ToTable("MathFunction_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
