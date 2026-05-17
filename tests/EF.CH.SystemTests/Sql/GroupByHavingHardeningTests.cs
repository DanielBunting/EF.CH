using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin GROUP BY + HAVING translation across multi-column keys and
/// post-aggregate filters. ClickHouse supports SQL-standard HAVING, but EF
/// Core's translator can emit it either as a HAVING clause or as a nested
/// SELECT with a WHERE around the grouped subquery — the resulting SQL is
/// equivalent but the second form runs an extra projection. Pin the actual
/// shape so a future translator change is visible.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class GroupByHavingHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public GroupByHavingHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task GroupBySingleKey_HavingOnCount_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Sales
            .GroupBy(s => s.Region)
            .Where(g => g.Count() >= 2)
            .Select(g => new { Region = g.Key, Cnt = g.Count() })
            .OrderBy(r => r.Region)
            .ToListAsync();

        // Region distribution: eu=3, us=2, asia=1 → eu and us match (>=2).
        Assert.Equal(2, rows.Count);
        Assert.Equal("eu", rows[0].Region);
        Assert.Equal(3, rows[0].Cnt);
        Assert.Equal("us", rows[1].Region);
        Assert.Equal(2, rows[1].Cnt);
    }

    [Fact]
    public async Task GroupByMultiKey_HavingOnSum_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Sales
            .GroupBy(s => new { s.Region, s.Quarter })
            .Where(g => g.Sum(s => s.Amount) > 30)
            .Select(g => new { g.Key.Region, g.Key.Quarter, Total = g.Sum(s => s.Amount) })
            .OrderBy(r => r.Region).ThenBy(r => r.Quarter)
            .ToListAsync();

        // eu Q1: 10+15 = 25 (skip); eu Q2: 20 (skip); us Q1: 40 (keep);
        // us Q2: 5 (skip); asia Q1: 50 (keep). Ordered alphabetically by Region:
        // asia before us.
        Assert.Equal(2, rows.Count);
        Assert.Equal(("asia", "Q1", 50.0), (rows[0].Region, rows[0].Quarter, rows[0].Total));
        Assert.Equal(("us", "Q1", 40.0), (rows[1].Region, rows[1].Quarter, rows[1].Total));
    }

    [Fact]
    public async Task GroupBy_HavingOnNestedAggregate_TranslatesCorrectly()
    {
        // HAVING with a nested aggregate: keep groups where the max of a field
        // exceeds a threshold. Sum(Amount) inside the filter, Count() in projection.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Sales
            .GroupBy(s => s.Region)
            .Where(g => g.Max(s => s.Amount) >= 40)
            .Select(g => new { Region = g.Key, MaxAmt = g.Max(s => s.Amount), Cnt = g.Count() })
            .OrderBy(r => r.Region)
            .ToListAsync();

        // asia: max=50 (keep); us: max=40 (keep); eu: max=20 (skip).
        // Alphabetical: asia < us.
        Assert.Equal(2, rows.Count);
        Assert.Equal("asia", rows[0].Region);
        Assert.Equal(50.0, rows[0].MaxAmt);
        Assert.Equal("us", rows[1].Region);
        Assert.Equal(40.0, rows[1].MaxAmt);
    }

    [Fact]
    public async Task GroupBy_HavingTokenAppearsInGeneratedSql()
    {
        // Pin that the emitted SQL actually uses HAVING — not a nested-SELECT
        // workaround. ClickHouse accepts both, but HAVING is the standard
        // shape; a regression away from it would still be correct but slower.
        await using var ctx = await SeededAsync();

        var sql = ctx.Sales
            .GroupBy(s => s.Region)
            .Where(g => g.Count() >= 2)
            .Select(g => new { Region = g.Key, Cnt = g.Count() })
            .ToQueryString();

        Assert.Contains("HAVING", sql);
        Assert.Contains("GROUP BY", sql);
    }

    private async Task<GroupCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<GroupCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Sales.AddRange(
            new Sale { Id = 1, Region = "eu", Quarter = "Q1", Amount = 10 },
            new Sale { Id = 2, Region = "eu", Quarter = "Q1", Amount = 15 },
            new Sale { Id = 3, Region = "eu", Quarter = "Q2", Amount = 20 },
            new Sale { Id = 4, Region = "us", Quarter = "Q1", Amount = 40 },
            new Sale { Id = 5, Region = "us", Quarter = "Q2", Amount = 5 },
            new Sale { Id = 6, Region = "asia", Quarter = "Q1", Amount = 50 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class Sale
    {
        public uint Id { get; set; }
        public string Region { get; set; } = string.Empty;
        public string Quarter { get; set; } = string.Empty;
        public double Amount { get; set; }
    }

    public sealed class GroupCtx(DbContextOptions<GroupCtx> o) : DbContext(o)
    {
        public DbSet<Sale> Sales => Set<Sale>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Sale>(e =>
            {
                e.ToTable("GroupByHavingHardening_Sales");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
