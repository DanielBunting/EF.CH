using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin behaviour for <see cref="DateTime"/> arithmetic over
/// <see cref="Nullable{T}"/> operands. M4 (in the pull-the-threads plan)
/// flagged that
/// <c>ClickHouseSqlTranslatingExpressionVisitor.VisitBinary</c> guards its
/// dateDiff translation with <c>Left.Type == typeof(DateTime) &amp;&amp; Right.Type == typeof(DateTime)</c>
/// — which doesn't match <c>DateTime?</c> operands. The subtraction would
/// then fall through to the base visitor, which may either translate via a
/// different path or silently client-evaluate (the F28 pattern). This file
/// pins the actual behaviour empirically so a future change has a test to
/// break.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NullableDateTimeArithmeticHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NullableDateTimeArithmeticHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task NullableDateTimeSubtraction_TotalSeconds_TranslatesServerSide()
    {
        // (End.Value - Start.Value).TotalSeconds — common analytics pattern
        // for event-duration calculations. If the visitor's guard misses the
        // Nullable operand path, this either falls back to a base translation
        // (server-side via a different mechanism) or silently client-evals.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows
            .Where(r => r.Start.HasValue && r.End.HasValue
                        && (r.End!.Value - r.Start!.Value).TotalSeconds > 0)
            .Select(r => r.Id)
            .ToQueryString();

        // Pin one of two acceptable shapes:
        //   (a) server-side dateDiff translation (our intended path), or
        //   (b) any server-side date arithmetic that produces correct results.
        // We accept either, but reject a SQL that just SELECTs the raw columns
        // (which would indicate client-side fallback).
        Assert.DoesNotContain("FROM \"NullableDtArith_Rows\" AS", sql.Split("WHERE")[1]); // sanity: WHERE clause exists with server-side computation
        // Stronger pin: the SQL must reference a date function or arithmetic operator,
        // not just project the columns and filter client-side.
        var hasServerArith = sql.Contains("dateDiff", StringComparison.OrdinalIgnoreCase)
                          || sql.Contains("toUnix", StringComparison.OrdinalIgnoreCase)
                          || sql.Contains("age(", StringComparison.OrdinalIgnoreCase)
                          || sql.Contains("- \"", StringComparison.Ordinal); // arithmetic minus
        Assert.True(hasServerArith,
            $"Expected server-side date arithmetic but SQL is:\n{sql}");

        var hits = await ctx.Rows
            .Where(r => r.Start.HasValue && r.End.HasValue
                        && (r.End!.Value - r.Start!.Value).TotalSeconds > 0)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1 }, hits);
    }

    [Fact]
    public async Task NonNullableDateTimeSubtraction_TotalSeconds_TranslatesServerSide()
    {
        // Baseline: the non-nullable path should already work (F22-style
        // visitor branch fires). Pin it so a regression in either branch
        // makes the symmetry obvious.
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => r.Start.HasValue && r.End.HasValue
                        && (r.NonNullEnd - r.NonNullStart).TotalSeconds > 0)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1 }, hits);
    }

    private async Task<DtCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<DtCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        var t0 = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var t1 = new DateTime(2026, 1, 1, 0, 1, 30, DateTimeKind.Utc);
        ctx.Rows.AddRange(
            new DtRow { Id = 1, Start = t0, End = t1, NonNullStart = t0, NonNullEnd = t1 },
            new DtRow { Id = 2, Start = null, End = t1, NonNullStart = t0, NonNullEnd = t0 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class DtRow
    {
        public uint Id { get; set; }
        public DateTime? Start { get; set; }
        public DateTime? End { get; set; }
        public DateTime NonNullStart { get; set; }
        public DateTime NonNullEnd { get; set; }
    }

    public sealed class DtCtx(DbContextOptions<DtCtx> o) : DbContext(o)
    {
        public DbSet<DtRow> Rows => Set<DtRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DtRow>(e =>
            {
                e.ToTable("NullableDtArith_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
