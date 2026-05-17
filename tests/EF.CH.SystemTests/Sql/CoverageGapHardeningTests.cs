using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin behaviour for shapes the existing system tests don't exercise.
/// Each test corresponds to one of the M1/M5/L3 threads in the
/// "Pull-the-Threads" plan — they were identified as plausible bug surfaces by
/// the Explore-agent scout and are pinned here so a future regression has a
/// concrete test to break, even when there's no underlying bug today.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CoverageGapHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CoverageGapHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    // ───────────────────────────────────────────────────────────────────────
    // M1 — DateOnly[] / TimeOnly[] Contains via driver array-param binding
    //
    // We added a DateOnly ValueConverter in 10.1.x; the inline-expansion list
    // in ClickHouseSqlNullabilityProcessor.VisitIn covers DateTime/Nullable
    // but not DateOnly. If the driver's Array(Date) marshalling is correct
    // this passes via the regular has(@arr, x) path; if not, we'll know.
    // ───────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task DateOnlyArrayContains_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var allowed = new[]
        {
            new DateOnly(2026, 1, 2),
            new DateOnly(2026, 1, 4),
        };
        var hits = await ctx.Rows
            .Where(r => allowed.Contains(r.D))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task DateOnlyArrayContains_EmptyThenNonEmpty_BothExecute()
    {
        // Sibling of the F10 cache-poisoning shape but for DateOnly[].
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<DateOnly>().Contains(r.D)).ToListAsync();

        var allowed = new[] { new DateOnly(2026, 1, 3) };
        var hits = await ctx.Rows
            .Where(r => allowed.Contains(r.D))
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 3 }, hits);
    }

    // ───────────────────────────────────────────────────────────────────────
    // L3 — DateOnly in non-array contexts (PK, WHERE comparison, ORDER BY)
    //
    // The 10.1.5 DateOnly converter could have ripple effects on these paths.
    // ───────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task DateOnly_DirectColumnComparison_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var target = new DateOnly(2026, 1, 3);
        var hits = await ctx.Rows
            .Where(r => r.D == target)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 3 }, hits);
    }

    [Fact]
    public async Task DateOnly_RangeComparison_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var lo = new DateOnly(2026, 1, 2);
        var hi = new DateOnly(2026, 1, 4);
        var hits = await ctx.Rows
            .Where(r => r.D >= lo && r.D <= hi)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 3, 4 }, hits);
    }

    [Fact]
    public async Task DateOnly_OrderBy_SortsChronologically()
    {
        await using var ctx = await SeededAsync();

        var ordered = await ctx.Rows
            .OrderByDescending(r => r.D)
            .Select(r => r.Id)
            .ToListAsync();

        // Dates: 2026-01-01..04 → descending → ids 4, 3, 2, 1.
        Assert.Equal(new uint[] { 4, 3, 2, 1 }, ordered);
    }

    [Fact]
    public async Task DateOnly_GroupByKey_GroupsCorrectly()
    {
        await using var ctx = await SeededAsync();

        // Add a second row per date so groups have non-trivial Count.
        ctx.Rows.AddRange(
            new GapRow { Id = 11, D = new DateOnly(2026, 1, 1), CompoundKeyA = 11, CompoundKeyB = "x" },
            new GapRow { Id = 12, D = new DateOnly(2026, 1, 1), CompoundKeyA = 12, CompoundKeyB = "y" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var groups = await ctx.Rows
            .GroupBy(r => r.D)
            .Select(g => new { D = g.Key, N = g.LongCount() })
            .OrderBy(g => g.D)
            .ToListAsync();

        Assert.Equal(4, groups.Count);
        Assert.Equal(3L, groups[0].N);  // 2026-01-01 has rows 1, 11, 12
        Assert.Equal(1L, groups[1].N);  // 2026-01-02
        Assert.Equal(1L, groups[2].N);  // 2026-01-03
        Assert.Equal(1L, groups[3].N);  // 2026-01-04
    }

    // ───────────────────────────────────────────────────────────────────────
    // M5 (deferred) — Composite-key tuple Contains
    //
    // `pairs.Contains(new ValueTuple<uint, string>(r.A, r.B))` is rejected by
    // EF Core's LINQ visitor with "could not be translated" before reaching the
    // provider — it's an EF Core upstream gap, not an EF.CH bug. Documented in
    // limitations.md; users wanting `WHERE (a, b) IN ((1, 'x'), (2, 'y'))` should
    // compose a chained `OR` predicate or use FromSqlInterpolated for now.
    // ───────────────────────────────────────────────────────────────────────

    private async Task<GapCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<GapCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new GapRow { Id = 1, D = new DateOnly(2026, 1, 1), CompoundKeyA = 1, CompoundKeyB = "one" },
            new GapRow { Id = 2, D = new DateOnly(2026, 1, 2), CompoundKeyA = 2, CompoundKeyB = "two" },
            new GapRow { Id = 3, D = new DateOnly(2026, 1, 3), CompoundKeyA = 3, CompoundKeyB = "three" },
            new GapRow { Id = 4, D = new DateOnly(2026, 1, 4), CompoundKeyA = 4, CompoundKeyB = "four" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class GapRow
    {
        public uint Id { get; set; }
        public DateOnly D { get; set; }
        public uint CompoundKeyA { get; set; }
        public string CompoundKeyB { get; set; } = "";
    }

    public sealed class GapCtx(DbContextOptions<GapCtx> o) : DbContext(o)
    {
        public DbSet<GapRow> Rows => Set<GapRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<GapRow>(e =>
            {
                e.ToTable("CoverageGap_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
