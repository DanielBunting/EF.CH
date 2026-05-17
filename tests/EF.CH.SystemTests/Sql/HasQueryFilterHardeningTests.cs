using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>HasQueryFilter</c> — EF Core's global WHERE clause that
/// gets AND-ed onto every query against the entity. Common use cases are
/// soft-delete (<c>!IsDeleted</c>) and multi-tenancy (<c>TenantId == current</c>).
/// The filter must:
/// <list type="bullet">
///   <item>Apply automatically to every query.</item>
///   <item>Compose with user-supplied <c>Where</c> via AND.</item>
///   <item>Be bypassable via <c>IgnoreQueryFilters()</c>.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class HasQueryFilterHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public HasQueryFilterHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DefaultQuery_AutomaticallyAppliesQueryFilter()
    {
        // Filter is `!IsDeleted`. Of 5 seed rows, 2 have IsDeleted = true and
        // should be invisible to the default DbSet query.
        await using var ctx = await SeededAsync();

        var visible = await ctx.Rows.OrderBy(r => r.Id).ToListAsync();

        Assert.Equal(3, visible.Count);
        Assert.All(visible, r => Assert.False(r.IsDeleted));
    }

    [Fact]
    public async Task IgnoreQueryFilters_ReturnsAllRowsIncludingDeleted()
    {
        await using var ctx = await SeededAsync();

        var all = await ctx.Rows.IgnoreQueryFilters().OrderBy(r => r.Id).ToListAsync();

        Assert.Equal(5, all.Count);
        Assert.Equal(2, all.Count(r => r.IsDeleted));
    }

    [Fact]
    public async Task UserWhere_ComposesWithQueryFilter_ViaAnd()
    {
        // User adds Where(r => r.Bucket == "a"). The query filter is still
        // applied; combined, only non-deleted rows in bucket "a" are returned.
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => r.Bucket == "a")
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Bucket "a" rows: 1 (not deleted), 4 (deleted) → only 1 visible.
        Assert.Equal(new uint[] { 1 }, ids);
    }

    [Fact]
    public async Task QueryFilter_AppearsInGeneratedSql()
    {
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.ToQueryString();

        // The filter expression references IsDeleted — pin it shows up in the
        // emitted SQL when the filter is active.
        Assert.Contains("IsDeleted", sql);
    }

    private async Task<FilterCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<FilterCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new FilterRow { Id = 1, Bucket = "a", IsDeleted = false },
            new FilterRow { Id = 2, Bucket = "b", IsDeleted = false },
            new FilterRow { Id = 3, Bucket = "c", IsDeleted = false },
            new FilterRow { Id = 4, Bucket = "a", IsDeleted = true  },
            new FilterRow { Id = 5, Bucket = "b", IsDeleted = true  });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class FilterRow
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public bool IsDeleted { get; set; }
    }

    public sealed class FilterCtx(DbContextOptions<FilterCtx> o) : DbContext(o)
    {
        public DbSet<FilterRow> Rows => Set<FilterRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<FilterRow>(e =>
            {
                e.ToTable("HasQueryFilter_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.HasQueryFilter(r => !r.IsDeleted);
            });
    }
}
