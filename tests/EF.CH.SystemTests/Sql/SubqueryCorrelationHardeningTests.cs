using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin subquery shapes that historically expose translator bugs:
/// <list type="bullet">
///   <item>EXISTS subquery in WHERE — outer column referenced from the inner SELECT.</item>
///   <item>Scalar subquery in projection — projecting an aggregate over a child table.</item>
///   <item>IN subquery — set membership via inner SELECT.</item>
///   <item>NOT EXISTS — the inverse of EXISTS, must produce different rows.</item>
/// </list>
/// ClickHouse 22+ supports correlated subqueries; earlier versions rejected
/// them. Pin that EF.CH emits the syntax that current ClickHouse accepts.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SubqueryCorrelationHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SubqueryCorrelationHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    // ClickHouse 25.6 requires opt-in for correlated subqueries via the
    // allow_experimental_correlated_subqueries setting. Apply it via
    // WithSetting on each query that uses an outer-column reference inside
    // a subquery.
    private const string CorrelatedSetting = "allow_experimental_correlated_subqueries";

    [Fact]
    public async Task ExistsSubquery_OuterColumnInInnerWhere_ReturnsCorrectRows()
    {
        await using var ctx = await SeededAsync();

        var users = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .Where(u => ctx.Orders.Any(o => o.UserId == u.Id))
            .OrderBy(u => u.Id)
            .Select(u => u.Id)
            .ToListAsync();

        // Users with at least one order: 1, 2, 4.
        Assert.Equal(new uint[] { 1, 2, 4 }, users);
    }

    [Fact]
    public async Task NotExistsSubquery_ReturnsUnmatchedRows()
    {
        await using var ctx = await SeededAsync();

        var orphan = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .Where(u => !ctx.Orders.Any(o => o.UserId == u.Id))
            .OrderBy(u => u.Id)
            .Select(u => u.Id)
            .ToListAsync();

        // User 3 has no order.
        Assert.Equal(new uint[] { 3, 5 }, orphan);
    }

    [Fact]
    public async Task ScalarSubqueryInProjection_AggregateChildTable_ReturnsCount()
    {
        await using var ctx = await SeededAsync();

        var counts = await ctx.Users
            .WithSetting(CorrelatedSetting, 1)
            .OrderBy(u => u.Id)
            .Select(u => new
            {
                u.Id,
                OrderCount = ctx.Orders.Count(o => o.UserId == u.Id),
            })
            .ToListAsync();

        // Order counts per user: 1→2, 2→1, 3→0, 4→1, 5→0.
        Assert.Equal(5, counts.Count);
        Assert.Equal(2, counts[0].OrderCount);
        Assert.Equal(1, counts[1].OrderCount);
        Assert.Equal(0, counts[2].OrderCount);
        Assert.Equal(1, counts[3].OrderCount);
        Assert.Equal(0, counts[4].OrderCount);
    }

    [Fact]
    public async Task InSubquery_OuterColumnNotReferenced_FiltersByPrecomputedSet()
    {
        await using var ctx = await SeededAsync();

        // Uncorrelated IN: orders for users in bucket "x".
        var orderIds = await (
            from o in ctx.Orders
            where ctx.Users.Where(u => u.Bucket == "x").Select(u => u.Id).Contains(o.UserId)
            orderby o.Id
            select o.Id
        ).ToListAsync();

        // Users in "x": 1, 2. Their orders: 100, 200, 101.
        Assert.Equal(new uint[] { 100, 101, 200 }, orderIds);
    }

    private async Task<SubCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<SubCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Users.AddRange(
            new SubUser { Id = 1, Bucket = "x" },
            new SubUser { Id = 2, Bucket = "x" },
            new SubUser { Id = 3, Bucket = "y" },
            new SubUser { Id = 4, Bucket = "y" },
            new SubUser { Id = 5, Bucket = "z" });
        ctx.Orders.AddRange(
            new SubOrder { Id = 100, UserId = 1 },
            new SubOrder { Id = 101, UserId = 1 },
            new SubOrder { Id = 200, UserId = 2 },
            new SubOrder { Id = 400, UserId = 4 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class SubUser
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
    }

    public sealed class SubOrder
    {
        public uint Id { get; set; }
        public uint UserId { get; set; }
    }

    public sealed class SubCtx(DbContextOptions<SubCtx> o) : DbContext(o)
    {
        public DbSet<SubUser> Users => Set<SubUser>();
        public DbSet<SubOrder> Orders => Set<SubOrder>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<SubUser>(e =>
            {
                e.ToTable("SubqueryHardening_Users");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<SubOrder>(e =>
            {
                e.ToTable("SubqueryHardening_Orders");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
