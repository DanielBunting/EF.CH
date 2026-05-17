using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin the edge cases of the F20/F30/F31 fix
/// (<c>ClickHouseAggregateMethodTranslator.TranslateAverage</c> +
/// <c>ClickHouseSqlNullabilityProcessor.VisitSqlUnary</c> defensive rewrite of
/// <c>Convert(nullable_operand, non_nullable_target)</c>). The primary tests
/// in <see cref="NullableAggregateHardeningTests"/> and
/// <see cref="NullableAggregateTypeMatrixHardeningTests"/> pin the cluster's
/// expected behaviour; this file pins the awkward shapes that a future
/// refactor could regress: empty groups, all-NULL groups, GroupBy + Average,
/// and explicit-cast selectors that would re-introduce the unsafe Convert.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NullableAggregateAverageHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NullableAggregateAverageHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Average_OverAllNullColumn_ReturnsNull()
    {
        // Every row has Value=NULL → avgOrNull should return NULL. EF Core
        // materialises that as default(int?)=null. Pin that we don't crash
        // with the CAST-to-non-nullable failure on this shape.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows
            .Where(r => r.Value == null)
            .AverageAsync(r => r.Value);

        Assert.Null(avg);
    }

    [Fact]
    public async Task Average_OverEmptyFilteredResult_ReturnsNull()
    {
        // Filter to zero rows. avgOrNull over empty → NULL. Same materialisation
        // as the all-NULL case but tests a different empty-group path.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows
            .Where(r => r.Id > 1000)
            .AverageAsync(r => r.Value);

        Assert.Null(avg);
    }

    [Fact]
    public async Task GroupBy_AverageOverNullableInt_PerGroupRespectsNulls()
    {
        // GroupBy + Average is a distinct translator path (aggregate inside a
        // group selector). Each group's average should ignore NULLs and the
        // Convert defensive rewrite must apply per-group.
        await using var ctx = await SeededAsync();

        var perGroup = await ctx.Rows
            .GroupBy(r => r.Bucket)
            .Select(g => new { Bucket = g.Key, Avg = g.Average(r => r.Value) })
            .OrderBy(x => x.Bucket)
            .ToListAsync();

        // Seeded: Bucket=0 → 10, NULL, 20 → avg 15. Bucket=1 → 30, NULL, 40 → avg 35.
        Assert.Equal(2, perGroup.Count);
        Assert.Equal(0, perGroup[0].Bucket);
        Assert.Equal(15.0, perGroup[0].Avg);
        Assert.Equal(1, perGroup[1].Bucket);
        Assert.Equal(35.0, perGroup[1].Avg);
    }

    [Fact]
    public async Task Average_OverNullableInt_ProjectedAsDouble_HandlesWidening()
    {
        // The selector explicitly widens to double? — this puts a Convert in
        // the expression tree. The defensive rewrite must handle the explicit
        // user cast, not just framework-injected ones.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => (double?)r.Value);

        Assert.Equal(25.0, avg);
    }

    [Fact]
    public async Task Average_OverNonNullableColumn_StillWorks_NoRegression()
    {
        // The defensive rewrite must NOT touch Convert when the operand isn't
        // nullable. Pin that non-nullable averages still produce the expected
        // unwrapped Float64 result.
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.NonNullValue);

        // Seeded NonNullValue: 1, 2, 3, 4, 5, 6 → avg 21/6 = 3.5.
        Assert.Equal(3.5, avg);
    }

    [Fact]
    public async Task Average_OverNullableInt_SecondInvocation_ReuseQueryShape()
    {
        // Pin that compiled-query reuse is safe — averaging twice in a row with
        // different filters should both bind correctly. (A regression that
        // mutated a shared mapping in-place would break the second call.)
        await using var ctx = await SeededAsync();

        var first = await ctx.Rows.Where(r => r.Bucket == 0).AverageAsync(r => r.Value);
        var second = await ctx.Rows.Where(r => r.Bucket == 1).AverageAsync(r => r.Value);

        Assert.Equal(15.0, first);
        Assert.Equal(35.0, second);
    }

    private async Task<AvgCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<AvgCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new AvgRow { Id = 1, Bucket = 0, Value = 10,   NonNullValue = 1 },
            new AvgRow { Id = 2, Bucket = 0, Value = null, NonNullValue = 2 },
            new AvgRow { Id = 3, Bucket = 0, Value = 20,   NonNullValue = 3 },
            new AvgRow { Id = 4, Bucket = 1, Value = 30,   NonNullValue = 4 },
            new AvgRow { Id = 5, Bucket = 1, Value = null, NonNullValue = 5 },
            new AvgRow { Id = 6, Bucket = 1, Value = 40,   NonNullValue = 6 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class AvgRow
    {
        public uint Id { get; set; }
        public int Bucket { get; set; }
        public int? Value { get; set; }
        public int NonNullValue { get; set; }
    }

    public sealed class AvgCtx(DbContextOptions<AvgCtx> o) : DbContext(o)
    {
        public DbSet<AvgRow> Rows => Set<AvgRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<AvgRow>(e =>
            {
                e.ToTable("NullableAvgHardening_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
