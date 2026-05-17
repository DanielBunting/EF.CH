using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.Tests.Sql;

/// <summary>
/// Pins SQL output for compositions of the custom LINQ operators that share the per-query
/// state registry (<c>ClickHouseQueryStateRegistry</c>). The registry was specifically
/// designed for safe composition; a future feature added without composing correctly could
/// break a pair without breaking the individual-feature tests — these tests catch that.
///
/// Composition pairs already pinned elsewhere are not duplicated:
/// <c>Final() + PreWhere()</c> lives in <see cref="SqlGenerationTests"/>'s
/// <c>PreWhere_WithFinal_GeneratesBothClauses</c>.
/// </summary>
public class FeatureCombinationTests
{
    [Fact]
    public void Final_PlusSample_BothClausesAppear()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .Final()
            .Sample(0.1)
            .Where(i => i.UserId > 0)
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("FINAL", sql);
        Assert.Contains("SAMPLE", sql);
    }

    [Fact]
    public void Final_PlusSampleWithOffset_OffsetValueAppears()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .Final()
            .Sample(0.25, 0.5)
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("FINAL", sql);
        Assert.Contains("SAMPLE", sql);
        Assert.Contains("0.5", sql);
    }

    [Fact]
    public void PreWhere_PlusWithSetting_BothClausesAppear()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .PreWhere(i => i.UserId > 10)
            .WithSetting("max_threads", 4)
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("PREWHERE", sql);
        Assert.Contains("SETTINGS", sql);
        Assert.Contains("max_threads", sql);
    }

    [Fact]
    public void AsSingleCte_PlusLimitBy_CteWrapsAndLimitByApplies()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .LimitBy(i => i.UserId, 5)
            .AsSingleCte("limited")
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("WITH", sql);
        Assert.Contains("limited", sql);
        Assert.Contains("LIMIT", sql);
        Assert.Contains("BY", sql);
    }

    [Fact]
    public void WithRollup_PlusWithRawFilter_BothClausesAppear()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .WithRawFilter("UserId > 0")
            .GroupBy(i => i.UserId)
            .Select(g => new { g.Key, Total = g.Count() })
            .WithRollup()
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("WITH ROLLUP", sql);
        Assert.Contains("UserId > 0", sql);
    }

    [Fact]
    public void ArrayJoin_PlusFinal_BothClausesAppear()
    {
        using var ctx = CreateContext();

        var sql = ctx.Items
            .Final()
            .ArrayJoin(i => i.Tags, (i, t) => new { i.Id, Tag = t })
            .ToQueryString();

        Console.WriteLine("Generated SQL: " + sql);
        Assert.Contains("FINAL", sql);
        Assert.Contains("ARRAY JOIN", sql);
    }

    private static FeatureCtx CreateContext()
    {
        var options = new DbContextOptionsBuilder<FeatureCtx>()
            .UseClickHouse("Host=localhost;Database=test")
            .EnableServiceProviderCaching(false)
            .Options;
        return new FeatureCtx(options);
    }

    public class FeatureCtx : DbContext
    {
        public FeatureCtx(DbContextOptions<FeatureCtx> options) : base(options) { }
        public DbSet<FeatureItem> Items => Set<FeatureItem>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<FeatureItem>(e =>
            {
                e.ToTable("feature_items");
                e.HasKey(x => x.Id);
                e.UseMergeTree(nameof(FeatureItem.Id));
                e.HasSampleBy(nameof(FeatureItem.Id));
                e.Property(x => x.Tags).HasColumnType("Array(String)");
            });
        }
    }

    public class FeatureItem
    {
        public int Id { get; set; }
        public int UserId { get; set; }
        public string[] Tags { get; set; } = Array.Empty<string>();
    }
}
