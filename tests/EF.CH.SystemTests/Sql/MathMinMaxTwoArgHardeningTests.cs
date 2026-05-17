using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>Math.Min(a, b)</c> and <c>Math.Max(a, b)</c> two-argument
/// translation. These are distinct from the aggregate <c>.Min()</c> /
/// <c>.Max()</c> — they take two scalar arguments and translate to
/// <c>least(a, b)</c> / <c>greatest(a, b)</c> in ClickHouse. A regression
/// that confuses the two would fall back to client-side evaluation.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MathMinMaxTwoArgHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MathMinMaxTwoArgHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MathMin_TwoColumns_ReturnsLesserPerRow()
    {
        await using var ctx = await SeededAsync();

        var pairs = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => new { r.Id, Lo = Math.Min(r.A, r.B) })
            .ToListAsync();

        // Pairs (A, B) → min: (1,5)→1, (10,3)→3, (-2,-7)→-7, (0,0)→0.
        Assert.Equal(new[] { 1, 3, -7, 0 }, pairs.Select(p => p.Lo));
    }

    [Fact]
    public async Task MathMax_TwoColumns_ReturnsGreaterPerRow()
    {
        await using var ctx = await SeededAsync();

        var pairs = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => new { r.Id, Hi = Math.Max(r.A, r.B) })
            .ToListAsync();

        // Pairs → max: 5, 10, -2, 0.
        Assert.Equal(new[] { 5, 10, -2, 0 }, pairs.Select(p => p.Hi));
    }

    [Fact]
    public async Task MathMin_ColumnAndConstant_ClampsToCeiling()
    {
        await using var ctx = await SeededAsync();

        // Math.Min(col, 5) effectively clamps the column to a ceiling of 5.
        var clamped = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => Math.Min(r.A, 5))
            .ToListAsync();

        // A values: 1, 10, -2, 0 → after Min(., 5): 1, 5, -2, 0.
        Assert.Equal(new[] { 1, 5, -2, 0 }, clamped);
    }

    [Fact]
    public async Task MathMax_InWhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Max(r.A, r.B) >= 10)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Max(A, B) per row: 5, 10, -2, 0 → only row 2 hits.
        Assert.Equal(new uint[] { 2 }, hits);
    }

    private async Task<MmCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MmCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MmRow { Id = 1, A = 1,  B = 5 },
            new MmRow { Id = 2, A = 10, B = 3 },
            new MmRow { Id = 3, A = -2, B = -7 },
            new MmRow { Id = 4, A = 0,  B = 0 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MmRow
    {
        public uint Id { get; set; }
        public int A { get; set; }
        public int B { get; set; }
    }

    public sealed class MmCtx(DbContextOptions<MmCtx> o) : DbContext(o)
    {
        public DbSet<MmRow> Rows => Set<MmRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MmRow>(e =>
            {
                e.ToTable("MathMinMaxTwoArg_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
