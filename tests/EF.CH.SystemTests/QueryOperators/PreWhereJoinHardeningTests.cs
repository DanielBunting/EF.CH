using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.QueryOperators;

/// <summary>
/// Hardening: pin <c>PreWhere</c> combined with <c>JOIN</c>. PREWHERE is a
/// MergeTree-only optimisation that ClickHouse runs before reading the
/// non-key columns; for a JOIN query, PREWHERE must apply to the left side
/// (the table being scanned) and not leak into the JOIN clause. A regression
/// in the translator could either drop the PREWHERE entirely or emit it in
/// the wrong place (joining a filtered subquery incorrectly).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class PreWhereJoinHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public PreWhereJoinHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task PreWhereOnLeft_JoinedWithRight_ReturnsCorrectRows()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Lefts
            .PreWhere(l => l.Score > 50)
            .Join(ctx.Rights,
                l => l.RightId,
                r => r.Id,
                (l, r) => new { l.Id, r.Label })
            .OrderBy(x => x.Id)
            .ToListAsync();

        // Lefts with Score > 50: L2 (60), L4 (90). Their RightIds: 1, 2.
        // Rights 1 = "alpha", 2 = "beta".
        Assert.Equal(2, rows.Count);
        Assert.Equal((2u, "alpha"), (rows[0].Id, rows[0].Label));
        Assert.Equal((4u, "beta"), (rows[1].Id, rows[1].Label));
    }

    [Fact]
    public async Task PreWhereOnLeft_EmittedSql_ContainsPreWhereAndJoin()
    {
        await using var ctx = await SeededAsync();

        var sql = ctx.Lefts
            .PreWhere(l => l.Score > 50)
            .Join(ctx.Rights, l => l.RightId, r => r.Id, (l, r) => new { l.Id, r.Label })
            .ToQueryString();

        Assert.Contains("PREWHERE", sql);
        Assert.Contains("JOIN", sql);
    }

    [Fact]
    public async Task PreWhereOnLeft_ZeroSurviving_ReturnsEmpty()
    {
        // PREWHERE filters every row out — JOIN must still execute cleanly.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Lefts
            .PreWhere(l => l.Score > 1_000_000)
            .Join(ctx.Rights, l => l.RightId, r => r.Id, (l, r) => new { l.Id, r.Label })
            .ToListAsync();

        Assert.Empty(rows);
    }

    private async Task<PwJCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<PwJCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Lefts.AddRange(
            new LeftRow { Id = 1, RightId = 1, Score = 10 },
            new LeftRow { Id = 2, RightId = 1, Score = 60 },
            new LeftRow { Id = 3, RightId = 2, Score = 30 },
            new LeftRow { Id = 4, RightId = 2, Score = 90 });
        ctx.Rights.AddRange(
            new RightRow { Id = 1, Label = "alpha" },
            new RightRow { Id = 2, Label = "beta" },
            new RightRow { Id = 3, Label = "gamma" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class LeftRow
    {
        public uint Id { get; set; }
        public uint RightId { get; set; }
        public int Score { get; set; }
    }

    public sealed class RightRow
    {
        public uint Id { get; set; }
        public string Label { get; set; } = string.Empty;
    }

    public sealed class PwJCtx(DbContextOptions<PwJCtx> o) : DbContext(o)
    {
        public DbSet<LeftRow> Lefts => Set<LeftRow>();
        public DbSet<RightRow> Rights => Set<RightRow>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<LeftRow>(e =>
            {
                e.ToTable("PreWhereJoin_Lefts");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<RightRow>(e =>
            {
                e.ToTable("PreWhereJoin_Rights");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
