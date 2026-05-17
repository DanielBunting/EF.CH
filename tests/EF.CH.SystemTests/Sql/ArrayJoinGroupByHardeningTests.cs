using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>ArrayJoin</c> composed with <c>GroupBy</c> over the
/// unnested element. This shape — "explode an array column and aggregate
/// per element" — is a common ClickHouse pattern for tag distributions /
/// event facet counts; pin that the translator emits a query that aggregates
/// over the unnested values, not the parent rows.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ArrayJoinGroupByHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ArrayJoinGroupByHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ArrayJoin_ThenGroupBy_CountsPerUnnestedElement()
    {
        await using var ctx = await SeededAsync();

        var counts = await ctx.Rows
            .ArrayJoin(r => r.Tags, (r, t) => new { Tag = t })
            .GroupBy(x => x.Tag)
            .Select(g => new { Tag = g.Key, Cnt = g.Count() })
            .OrderBy(x => x.Tag)
            .ToListAsync();

        // Across the seed:
        //   r1: a,b,c       (a,b,c counted +1 each)
        //   r2: a,b         (a,b counted +1 each)
        //   r3: c,d         (c,d counted +1 each)
        //   r4: (empty)     (no row contributed)
        // Totals: a=2, b=2, c=2, d=1.
        Assert.Equal(new[] { "a", "b", "c", "d" }, counts.Select(c => c.Tag));
        Assert.Equal(new[] { 2, 2, 2, 1 }, counts.Select(c => c.Cnt));
    }

    [Fact]
    public async Task ArrayJoin_ThenGroupByWithHaving_FiltersAggregateRows()
    {
        await using var ctx = await SeededAsync();

        var frequent = await ctx.Rows
            .ArrayJoin(r => r.Tags, (r, t) => new { Tag = t })
            .GroupBy(x => x.Tag)
            .Where(g => g.Count() >= 2)
            .Select(g => new { Tag = g.Key, Cnt = g.Count() })
            .OrderBy(x => x.Tag)
            .ToListAsync();

        // Tags with >= 2 occurrences: a, b, c (d=1 dropped).
        Assert.Equal(new[] { "a", "b", "c" }, frequent.Select(c => c.Tag));
        Assert.All(frequent, x => Assert.True(x.Cnt >= 2));
    }

    [Fact]
    public async Task ArrayJoin_OverEmptyArrays_DoesNotContributeRows()
    {
        // Row 4 has an empty Tags array. ArrayJoin (inner join semantics) must
        // drop it — pin that the GROUP BY result doesn't see a phantom row.
        await using var ctx = await SeededAsync();

        var totalCnt = await ctx.Rows
            .ArrayJoin(r => r.Tags, (r, t) => new { Tag = t })
            .CountAsync();

        // Total unnested rows: 3 + 2 + 2 + 0 = 7.
        Assert.Equal(7, totalCnt);
    }

    private async Task<AjGbCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<AjGbCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new AjGbRow { Id = 1, Tags = new[] { "a", "b", "c" } },
            new AjGbRow { Id = 2, Tags = new[] { "a", "b" } },
            new AjGbRow { Id = 3, Tags = new[] { "c", "d" } },
            new AjGbRow { Id = 4, Tags = Array.Empty<string>() });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class AjGbRow
    {
        public uint Id { get; set; }
        public string[] Tags { get; set; } = Array.Empty<string>();
    }

    public sealed class AjGbCtx(DbContextOptions<AjGbCtx> o) : DbContext(o)
    {
        public DbSet<AjGbRow> Rows => Set<AjGbRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<AjGbRow>(e =>
            {
                e.ToTable("ArrayJoinGroupBy_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Tags).HasColumnType("Array(String)");
            });
    }
}
