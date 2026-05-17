using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: edge cases of the F28/F34 fix
/// (<c>ClickHouseSqlTranslatingExpressionVisitor.VisitMethodCall</c> intercepts
/// <c>Math.Min/Max</c> before EF Core 10's base visitor declares them
/// untranslatable). The base tests in <see cref="MathMinMaxTwoArgHardeningTests"/>
/// and <see cref="MathTwoArgInWhereHardeningTests"/> cover the primary
/// shapes (int columns, WHERE / Select); this file pins the awkward shapes
/// that future refactors could regress.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MathMinMaxEdgeCaseHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MathMinMaxEdgeCaseHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MathMin_OverDoubleColumns_TranslatesServerSide()
    {
        // The fix has to handle non-int numeric overloads too. Math.Min(double, double)
        // routes to greatest()/least() the same way.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Min(r.D1, r.D2) >= 1.5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Pairs (D1, D2): (0.5, 2.0)→0.5, (1.6, 1.7)→1.6, (3.0, 2.5)→2.5, (0.0, 0.0)→0.0.
        // Min >= 1.5: rows 2 (min 1.6) and 3 (min 2.5).
        Assert.Equal(new uint[] { 2, 3 }, hits);
    }

    [Fact]
    public async Task MathMax_OverLongColumns_TranslatesServerSide()
    {
        // long (Int64) is a distinct CLR type from int; the fix should handle it
        // without needing per-type branches.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Max(r.L1, r.L2) >= 100L)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Pairs (L1, L2): (1, 50)→50, (10, 200)→200, (-1, -2)→-1, (99, 101)→101.
        // Max >= 100: rows 2, 4.
        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task MathMin_OverNullableIntColumns_TranslatesServerSide()
    {
        // Nullable inputs are common in real schemas. ClickHouse's least() handles
        // Nullable() arguments natively (returns Nullable(min(...))); the fix must
        // not strip nullability or emit a non-nullable cast.
        await using var ctx = await SeededAsync();

        // Filter for rows where both NA and NB are non-null AND the min of them is >= 5.
        var hits = await ctx.Rows
            .Where(r => r.NA != null && r.NB != null && Math.Min(r.NA!.Value, r.NB!.Value) >= 5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Pairs (NA, NB): (1, 5)→1, (10, 3)→3, (null, 7)→excluded, (8, 9)→8.
        // Both-non-null AND min >= 5: row 4.
        Assert.Equal(new uint[] { 4 }, hits);
    }

    [Fact]
    public async Task MathMin_ColumnAndLiteral_InWhere_TranslatesServerSide()
    {
        // Math.Min(col, literal): the second arg is a constant, not a column. The
        // visit-each-argument path must accept SqlConstantExpression on either side.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Min(r.A, 5) <= 5)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Min(A, 5) <= 5 means A < 5 or A >= 5 (clamped to 5, then <= 5 is always true).
        // Actually: Min(A, 5) is min(A, 5); always <= 5 → matches all rows.
        Assert.Equal(new uint[] { 1, 2, 3, 4 }, hits);
    }

    [Fact]
    public async Task MathMax_InsideOrderBy_TranslatesServerSide()
    {
        // ORDER BY context exercises a different visitor path than WHERE/Select.
        // Pin that the interception fires for ordering too.
        await using var ctx = await SeededAsync();

        var ordered = await ctx.Rows
            .OrderBy(r => Math.Max(r.A, r.B))
            .Select(r => r.Id)
            .ToListAsync();

        // Max per row: (1,5)→5, (10,3)→10, (-2,-7)→-2, (8,9)→9. Sorted ascending: -2, 5, 9, 10.
        // → rows 3, 1, 4, 2.
        Assert.Equal(new uint[] { 3, 1, 4, 2 }, ordered);
    }

    [Fact]
    public async Task MathMin_AsProjectedExpressionInGroupBy_TranslatesServerSide()
    {
        // Math.Min as the group key. The fix's interception must survive a
        // GroupBy reducer's expression rewriting.
        await using var ctx = await SeededAsync();

        var groups = await ctx.Rows
            .GroupBy(r => Math.Min(r.A, r.B))
            .Select(g => new { Min = g.Key, Count = g.Count() })
            .OrderBy(g => g.Min)
            .ToListAsync();

        // Min per row: 1, 3, -7, 8. All distinct → 4 groups of 1.
        Assert.Equal(4, groups.Count);
        Assert.Equal(new[] { -7, 1, 3, 8 }, groups.Select(g => g.Min));
        Assert.All(groups, g => Assert.Equal(1, g.Count));
    }

    [Fact]
    public async Task MathMin_OfArithmeticExpressions_TranslatesServerSide()
    {
        // Arguments themselves are arithmetic expressions, not bare columns. The
        // Visit(args) call must recursively translate the expression sub-tree.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Min(r.A + 1, r.B * 2) >= 4)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // (A+1, B*2) per row: (2, 10)→2, (11, 6)→6, (-1, -14)→-14, (9, 18)→9.
        // Min >= 4: rows 2 (min 6), 4 (min 9).
        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task MathMin_NestedInsideMathMax_TranslatesServerSide()
    {
        // Nested Math.Min/Max - the outer call recurses into the inner one.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => Math.Max(Math.Min(r.A, r.B), 5) >= 7)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Min(A,B): 1, 3, -7, 8 → Max(., 5): 5, 5, 5, 8. >= 7: row 4 only.
        Assert.Equal(new uint[] { 4 }, hits);
    }

    private async Task<EdgeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EdgeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new EdgeRow { Id = 1, A = 1,  B = 5,  L1 = 1,   L2 = 50,  D1 = 0.5, D2 = 2.0, NA = 1,    NB = 5 },
            new EdgeRow { Id = 2, A = 10, B = 3,  L1 = 10,  L2 = 200, D1 = 1.6, D2 = 1.7, NA = 10,   NB = 3 },
            new EdgeRow { Id = 3, A = -2, B = -7, L1 = -1,  L2 = -2,  D1 = 3.0, D2 = 2.5, NA = null, NB = 7 },
            new EdgeRow { Id = 4, A = 8,  B = 9,  L1 = 99,  L2 = 101, D1 = 0.0, D2 = 0.0, NA = 8,    NB = 9 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class EdgeRow
    {
        public uint Id { get; set; }
        public int A { get; set; }
        public int B { get; set; }
        public long L1 { get; set; }
        public long L2 { get; set; }
        public double D1 { get; set; }
        public double D2 { get; set; }
        public int? NA { get; set; }
        public int? NB { get; set; }
    }

    public sealed class EdgeCtx(DbContextOptions<EdgeCtx> o) : DbContext(o)
    {
        public DbSet<EdgeRow> Rows => Set<EdgeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EdgeRow>(e =>
            {
                e.ToTable("MathMinMaxEdge_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
