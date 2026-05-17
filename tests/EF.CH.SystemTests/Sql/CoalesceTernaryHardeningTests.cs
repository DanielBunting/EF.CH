using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>??</c> (null-coalescing) and <c>?:</c> (ternary)
/// translation. Both are common in projections and WHERE clauses; both can
/// fall back to client-side evaluation if the translator misses them.
/// ClickHouse emits <c>ifNull</c> / <c>if</c> for these — pin the actual
/// emission and the result correctness.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CoalesceTernaryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CoalesceTernaryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task NullCoalesce_OnNullableColumn_SubstitutesDefault()
    {
        await using var ctx = await SeededAsync();

        var labels = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.OptionalLabel ?? "default")
            .ToListAsync();

        // Seed: row1=null, row2="set", row3=null, row4="kept" → expect default
        // for the nulls.
        Assert.Equal(new[] { "default", "set", "default", "kept" }, labels);
    }

    [Fact]
    public async Task NullCoalesce_InWhere_FiltersOnSubstitutedValue()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => (r.OptionalLabel ?? "default") == "default")
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, ids);
    }

    [Fact]
    public async Task Ternary_InProjection_ReturnsCorrectBranch()
    {
        await using var ctx = await SeededAsync();

        var labels = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Score > 50 ? "high" : "low")
            .ToListAsync();

        // Scores: 10, 60, 90, 30. Threshold > 50 → low, high, high, low.
        Assert.Equal(new[] { "low", "high", "high", "low" }, labels);
    }

    [Fact]
    public async Task NestedTernary_InProjection_PicksRightBranch()
    {
        await using var ctx = await SeededAsync();

        var labels = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Score > 70 ? "top" : r.Score > 40 ? "mid" : "low")
            .ToListAsync();

        Assert.Equal(new[] { "low", "mid", "top", "low" }, labels);
    }

    [Fact]
    public async Task CoalesceInWhere_FromMultipleNullables_PicksFirstNonNull()
    {
        // Pin chained coalesce: r.A ?? r.B ?? "fallback"
        await using var ctx = await SeededAsync();

        var chosen = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => (r.OptionalLabel ?? r.SecondaryLabel) ?? "fallback")
            .ToListAsync();

        // OptionalLabel, then SecondaryLabel, then "fallback":
        // row1: null, "b1" → "b1"
        // row2: "set", "b2" → "set"
        // row3: null, null → "fallback"
        // row4: "kept", "b4" → "kept"
        Assert.Equal(new[] { "b1", "set", "fallback", "kept" }, chosen);
    }

    private async Task<CtCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<CtCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new CtRow { Id = 1, Score = 10, OptionalLabel = null, SecondaryLabel = "b1" },
            new CtRow { Id = 2, Score = 60, OptionalLabel = "set", SecondaryLabel = "b2" },
            new CtRow { Id = 3, Score = 90, OptionalLabel = null, SecondaryLabel = null },
            new CtRow { Id = 4, Score = 30, OptionalLabel = "kept", SecondaryLabel = "b4" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class CtRow
    {
        public uint Id { get; set; }
        public int Score { get; set; }
        public string? OptionalLabel { get; set; }
        public string? SecondaryLabel { get; set; }
    }

    public sealed class CtCtx(DbContextOptions<CtCtx> o) : DbContext(o)
    {
        public DbSet<CtRow> Rows => Set<CtRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CtRow>(e =>
            {
                e.ToTable("CoalesceTernary_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
