using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.QueryProfiling;

/// <summary>
/// Hardening: pin that <c>ExplainPlanAsync</c> survives every distinct query
/// shape ClickHouse cares about. <see cref="ExplainVariantsTests"/> covers
/// the six EXPLAIN variants on a basic <c>SELECT</c>; this file pins the
/// orthogonal axis — does the EXPLAIN integration handle each non-trivial
/// shape (JOIN, GROUP BY, ARRAY JOIN, FINAL, CTE)?
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ExplainAcrossShapesHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExplainAcrossShapesHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Explain_OnInnerJoinQuery_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query =
            from a in ctx.LeftRows
            join b in ctx.RightRows on a.RightId equals b.Id
            select new { a.Id, b.Label };

        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
    }

    [Fact]
    public async Task Explain_OnGroupByAggregate_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query = ctx.LeftRows
            .GroupBy(r => r.Bucket)
            .Select(g => new { Bucket = g.Key, Total = g.Sum(r => r.Value) });

        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
        Assert.Contains(r.Output, line =>
            line.Contains("Aggregat", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task Explain_OnArrayJoinQuery_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query = ctx.LeftRows
            .ArrayJoin(r => r.Tags, (r, t) => new { r.Id, Tag = t });

        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
        Assert.Contains(r.Output, line =>
            line.Contains("ArrayJoin", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task Explain_OnFinalQuery_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query = ctx.LeftRows.Final();
        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
    }

    [Fact]
    public async Task Explain_OnCteWrappedQuery_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query = ctx.LeftRows
            .Where(r => r.Value > 0)
            .AsSingleCte("v");

        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
    }

    [Fact]
    public async Task Explain_OnOrderedLimitQuery_ReturnsPlan()
    {
        await using var ctx = await SeededAsync();

        var query = ctx.LeftRows.OrderByDescending(r => r.Value).Take(10);

        var r = await query.ExplainPlanAsync(ctx);
        Assert.NotEmpty(r.Output);
        // Sorting/limiting should be visible somewhere in the plan.
        Assert.Contains(r.Output, line =>
            line.Contains("Sort", StringComparison.OrdinalIgnoreCase)
            || line.Contains("Limit", StringComparison.OrdinalIgnoreCase));
    }

    private async Task<ExplainCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<ExplainCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= 50; i++)
        {
            ctx.LeftRows.Add(new LeftRow
            {
                Id = i,
                RightId = (i % 5) + 1,
                Value = (int)i,
                Bucket = (i % 3) switch { 0 => "a", 1 => "b", _ => "c" },
                Tags = new[] { "t1", "t2" },
            });
        }
        for (uint i = 1; i <= 6; i++)
            ctx.RightRows.Add(new RightRow { Id = i, Label = $"L{i}" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class LeftRow
    {
        public uint Id { get; set; }
        public uint RightId { get; set; }
        public int Value { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public string[] Tags { get; set; } = Array.Empty<string>();
    }

    public sealed class RightRow
    {
        public uint Id { get; set; }
        public string Label { get; set; } = string.Empty;
    }

    public sealed class ExplainCtx(DbContextOptions<ExplainCtx> o) : DbContext(o)
    {
        public DbSet<LeftRow> LeftRows => Set<LeftRow>();
        public DbSet<RightRow> RightRows => Set<RightRow>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<LeftRow>(e =>
            {
                e.ToTable("ExplainShapes_Left");
                e.HasKey(x => x.Id);
                // ReplacingMergeTree so the FINAL fact below has a valid target;
                // plain MergeTree rejects FINAL with ILLEGAL_FINAL.
                e.UseReplacingMergeTree(x => x.Id);
                e.Property(x => x.Tags).HasColumnType("Array(String)");
            });
            mb.Entity<RightRow>(e =>
            {
                e.ToTable("ExplainShapes_Right");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
