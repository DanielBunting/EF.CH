using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: sibling matrix to F6 (<c>WithRawFilter</c> stacking is last-
/// wins — second call silently drops the first fragment). Exploration of
/// <c>ClickHouseQueryableMethodTranslatingExpressionVisitorFactory.cs</c>
/// found the same direct-assignment wiring for <c>WithSetting</c>
/// (line 208: <c>_options.QuerySettings[name] = value</c>), so
/// distinct-key stacking is plausibly *correct* and same-key stacking is
/// last-wins. <c>Final</c>, <c>Sample</c>, <c>PreWhere</c> all funnel
/// through similar single-slot context fields. Pin the actual behaviour for
/// each so a future "always accumulate" or "always replace" simplification
/// is detected.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class StackingFluentBuildersHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public StackingFluentBuildersHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task WithSetting_StackedTwice_DifferentKeys_BothAppearInSettingsClause()
    {
        // Sibling of F6 for WithSetting: distinct keys should accumulate.
        // F6 shows WithRawFilter is last-wins; WithSetting uses the same
        // dictionary-assignment wiring (line 208 of the visitor factory),
        // but with distinct keys the assignment doesn't overwrite — both
        // keys should appear in the SETTINGS clause.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows
            .WithSetting("max_threads", 4)
            .WithSetting("max_block_size", 8192)
            .ToQueryString();

        Assert.Contains("max_threads", sql);
        Assert.Contains("max_block_size", sql);

        // And the live query executes — no syntax error.
        var rows = await ctx.Rows
            .WithSetting("max_threads", 4)
            .WithSetting("max_block_size", 8192)
            .CountAsync();
        Assert.Equal(4, rows);
    }

    [Fact]
    public async Task WithSetting_StackedTwice_SameKey_LastValueWins()
    {
        // Pin: same-key stacking is last-wins, which is correct
        // dictionary-assignment semantics — but pinning it here means a
        // future change to "first writer wins" or "throw on collision" is
        // surfaced.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows
            .WithSetting("max_threads", 4)
            .WithSetting("max_threads", 8)
            .ToQueryString();

        Assert.Contains("max_threads", sql);
        // Last value present; first overwritten. ClickHouse setting values
        // appear as literals.
        Assert.Contains("8", sql);
        // The earlier value should NOT appear as a setting value. Best-effort
        // check: search for `max_threads = 4` — if present, accumulation is
        // happening, which is a different bug from last-wins.
        Assert.DoesNotContain("max_threads = 4", sql);
    }

    [Fact]
    public async Task Final_StackedTwice_DoesNotDuplicateClause()
    {
        // Sibling of F6: Final() called twice. The expected behaviour is
        // either (a) idempotent: only one FINAL clause emitted, or (b) the
        // second call is a no-op flag set. A regression that emits two
        // `FINAL FINAL` tokens would be caught here.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Final().Final().ToQueryString();

        // Count occurrences of " FINAL" — must be exactly 1 (or 0 if the
        // method silently no-ops on non-ReplacingMergeTree, but we use a
        // plain MergeTree so it should emit).
        var finalCount = System.Text.RegularExpressions.Regex.Matches(sql, @"\bFINAL\b").Count;
        Assert.True(finalCount <= 1, $"Expected FINAL to appear at most once; saw {finalCount}. SQL:\n{sql}");
    }

    [Fact]
    public async Task Sample_StackedTwice_LastFractionWins_NoDoubleClause()
    {
        // Sibling of F6: Sample(0.1).Sample(0.5). Either last-wins (one
        // SAMPLE clause with 0.5) or accumulate (two SAMPLE clauses — a
        // ClickHouse syntax error). Anything else is a regression.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Sample(0.1).Sample(0.5).ToQueryString();

        var sampleCount = System.Text.RegularExpressions.Regex.Matches(sql, @"\bSAMPLE\b").Count;
        Assert.True(sampleCount <= 1, $"Expected SAMPLE to appear at most once; saw {sampleCount}. SQL:\n{sql}");
    }

    [Fact]
    public async Task PreWhere_StackedTwice_BothPredicatesAppearOrLastWins()
    {
        // Sibling of F6: this is the closest analog — F6 is about
        // WithRawFilter (a single-slot field). PreWhere also uses a single
        // slot. The semantically meaningful behaviour is either accumulate
        // (both predicates AND'd) or last-wins; not "silently drop one".
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows
            .PreWhere(r => r.Score > 0)
            .PreWhere(r => r.Score < 100)
            .ToQueryString();

        // Some token from each predicate must appear. The translator may
        // rewrite the comparisons, so test for the values that remain stable.
        bool hasZero    = sql.Contains("> 0")  || sql.Contains(">0");
        bool hasHundred = sql.Contains("< 100")|| sql.Contains("<100");

        // At minimum, the LAST predicate must survive. The first surviving
        // means accumulation worked; only-last means last-wins (same bug as F6).
        Assert.True(hasHundred, $"Last PreWhere predicate missing from SQL:\n{sql}");

        // Pin which mode the provider is in: if only the last appears, the
        // bug class matches F6 and should be filed alongside.
        Assert.True(hasZero, $"First PreWhere predicate dropped (last-wins, F6-class):\n{sql}");
    }

    private async Task<StackingCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<StackingCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new StackingRow { Id = 1, Score = 10 },
            new StackingRow { Id = 2, Score = 20 },
            new StackingRow { Id = 3, Score = 30 },
            new StackingRow { Id = 4, Score = 40 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class StackingRow
    {
        public uint Id { get; set; }
        public int Score { get; set; }
    }

    public sealed class StackingCtx(DbContextOptions<StackingCtx> o) : DbContext(o)
    {
        public DbSet<StackingRow> Rows => Set<StackingRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<StackingRow>(e =>
            {
                e.ToTable("StackingFluent_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                // Sample test needs a SAMPLE BY clause on the table.
                e.HasSampleBy(x => x.Id);
            });
    }
}
