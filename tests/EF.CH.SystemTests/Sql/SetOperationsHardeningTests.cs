using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin set-operation translation (<c>Union</c>, <c>UnionAll</c>,
/// <c>Intersect</c>, <c>Except</c>). ClickHouse rejects bare <c>UNION</c> —
/// it must be <c>UNION ALL</c> or <c>UNION DISTINCT</c>. EF.CH's SQL
/// generator handles this via <c>GenerateSetOperation</c> override; a
/// regression there would silently fail every query that uses LINQ's
/// <c>Union</c>/<c>Concat</c>.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SetOperationsHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SetOperationsHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Union_DistinctSemantics_DeduplicatesAcrossSources()
    {
        // LINQ Union has set semantics (distinct).
        await using var ctx = await SeededAsync();

        var ids = await ctx.LeftRows.Select(r => r.Key)
            .Union(ctx.RightRows.Select(r => r.Key))
            .OrderBy(k => k)
            .ToListAsync();

        // Left: 1,2,3; Right: 2,3,4. Union (distinct): 1,2,3,4.
        Assert.Equal(new[] { 1, 2, 3, 4 }, ids);
    }

    [Fact]
    public async Task Concat_AllSemantics_KeepsDuplicates()
    {
        // LINQ Concat = UNION ALL.
        await using var ctx = await SeededAsync();

        var ids = await ctx.LeftRows.Select(r => r.Key)
            .Concat(ctx.RightRows.Select(r => r.Key))
            .OrderBy(k => k)
            .ToListAsync();

        // Left: 1,2,3; Right: 2,3,4 → all 6 rows preserved.
        Assert.Equal(new[] { 1, 2, 2, 3, 3, 4 }, ids);
    }

    [Fact]
    public async Task GeneratedSql_UnionContainsAllOrDistinct_NeverBareUnion()
    {
        await using var ctx = await SeededAsync();

        var sql1 = ctx.LeftRows.Select(r => r.Key)
            .Union(ctx.RightRows.Select(r => r.Key))
            .ToQueryString();

        var sql2 = ctx.LeftRows.Select(r => r.Key)
            .Concat(ctx.RightRows.Select(r => r.Key))
            .ToQueryString();

        // ClickHouse rejects bare UNION. The provider must emit ALL or DISTINCT.
        Assert.True(sql1.Contains("UNION ALL", StringComparison.Ordinal)
                    || sql1.Contains("UNION DISTINCT", StringComparison.Ordinal),
            $"Union must emit UNION ALL or UNION DISTINCT, not bare UNION. Got:\n{sql1}");

        Assert.True(sql2.Contains("UNION ALL", StringComparison.Ordinal)
                    || sql2.Contains("UNION DISTINCT", StringComparison.Ordinal),
            $"Concat must emit UNION ALL or UNION DISTINCT, not bare UNION. Got:\n{sql2}");
    }

    [Fact]
    public async Task Intersect_ReturnsCommonKeys()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.LeftRows.Select(r => r.Key)
            .Intersect(ctx.RightRows.Select(r => r.Key))
            .OrderBy(k => k)
            .ToListAsync();

        // Common to both: 2, 3.
        Assert.Equal(new[] { 2, 3 }, ids);
    }

    [Fact]
    public async Task Except_ReturnsLeftOnly()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.LeftRows.Select(r => r.Key)
            .Except(ctx.RightRows.Select(r => r.Key))
            .OrderBy(k => k)
            .ToListAsync();

        // Left minus right: 1.
        Assert.Equal(new[] { 1 }, ids);
    }

    private async Task<SetCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<SetCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.LeftRows.AddRange(
            new LeftRow { Id = 1, Key = 1 },
            new LeftRow { Id = 2, Key = 2 },
            new LeftRow { Id = 3, Key = 3 });
        ctx.RightRows.AddRange(
            new RightRow { Id = 1, Key = 2 },
            new RightRow { Id = 2, Key = 3 },
            new RightRow { Id = 3, Key = 4 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class LeftRow
    {
        public uint Id { get; set; }
        public int Key { get; set; }
    }

    public sealed class RightRow
    {
        public uint Id { get; set; }
        public int Key { get; set; }
    }

    public sealed class SetCtx(DbContextOptions<SetCtx> o) : DbContext(o)
    {
        public DbSet<LeftRow> LeftRows => Set<LeftRow>();
        public DbSet<RightRow> RightRows => Set<RightRow>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<LeftRow>(e =>
            {
                e.ToTable("SetOps_Left");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<RightRow>(e =>
            {
                e.ToTable("SetOps_Right");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
