using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: sibling matrix to F28 (<c>Math.Max(col, col)</c> in WHERE fails
/// with "could not be translated" though it succeeds in <c>Select</c>). The
/// translator entries at
/// <c>ClickHouseMathMethodTranslator.cs:98–137</c> all wrap with
/// <c>WrapWithClrCast</c>, so the asymmetry may be specific to a single
/// function shape or may extend to every two-arg <c>Math</c> method. Pin both
/// directions to localise the bug.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MathTwoArgInWhereHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MathTwoArgInWhereHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MathMin_TwoColumns_InWhere_FiltersServerSide()
    {
        // Sibling of F28 (Math.Max in WHERE) — the least() shape.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Min(r.A, r.B) >= 5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Per-row min(A,B): (1,5)→1, (10,3)→3, (-2,-7)→-7, (8,9)→8 — only row 4.
        Assert.Equal(new uint[] { 4 }, hits);
    }

    [Fact]
    public async Task MathPow_ColumnAndConstant_InWhere_FiltersServerSide()
    {
        // Sibling of F28: pow() shape. Translator wraps with
        // WrapWithClrCast(double), but predicate context may diverge.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Pow(r.A, 2) >= 50)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // A^2 per row: 1, 100, 4, 64 → rows with A^2>=50 are 2,4.
        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task MathRound_TwoArg_InWhere_FiltersServerSide()
    {
        // Math.Round(value, digits) — two-arg variant.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Round(r.D, 1) >= 1.5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // D values: 0.05, 2.55, 1.49, 1.95 → rounded-to-1dp: 0.1, 2.6, 1.5, 2.0.
        Assert.Equal(new uint[] { 2, 3, 4 }, hits);
    }

    [Fact]
    public async Task MathAtan2_InWhere_FiltersServerSide()
    {
        // Math.Atan2(y, x) — two-arg, returns double.
        await using var ctx = await SeededAsync();

        // Atan2(B, A) > 0 means the point (A, B) is in upper half plane (B>0).
        var hits = await ctx.Rows
            .Where(r => Math.Atan2(r.B, r.A) > 0)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // B per row: 5, 3, -7, 9 → atan2>0 for rows with B>0: 1, 2, 4.
        Assert.Equal(new uint[] { 1, 2, 4 }, hits);
    }

    [Fact]
    public async Task MathAbs_InWhere_BaselineSingleArgWorks()
    {
        // Baseline (single-arg): Math.Abs in WHERE has always worked — pin it
        // so a regression in the single-arg path is also caught.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Abs(r.A - r.B) >= 5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // |A-B| per row: |1-5|=4, |10-3|=7, |-2-(-7)|=5, |8-9|=1 → rows 2, 3.
        Assert.Equal(new uint[] { 2, 3 }, hits);
    }

    private async Task<MmCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MmCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MmRow { Id = 1, A = 1,  B = 5,  D = 0.05 },
            new MmRow { Id = 2, A = 10, B = 3,  D = 2.55 },
            new MmRow { Id = 3, A = -2, B = -7, D = 1.49 },
            new MmRow { Id = 4, A = 8,  B = 9,  D = 1.95 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MmRow
    {
        public uint Id { get; set; }
        public int A { get; set; }
        public int B { get; set; }
        public double D { get; set; }
    }

    public sealed class MmCtx(DbContextOptions<MmCtx> o) : DbContext(o)
    {
        public DbSet<MmRow> Rows => Set<MmRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MmRow>(e =>
            {
                e.ToTable("MathTwoArgInWhere_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
