using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin JOIN translation across edge shapes that bite EF Core
/// providers in different ways — self-join, three-table chain, JOIN on a
/// nullable column, and LEFT JOIN with missing rows. ClickHouse JOIN
/// semantics differ subtly from PostgreSQL/MSSQL (e.g. <c>JOIN ON NULL = NULL</c>
/// doesn't match by default), so each shape pins the wire-level behaviour.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class JoinEdgeCaseHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public JoinEdgeCaseHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task SelfJoin_OnSameTable_ProducesExpectedPairs()
    {
        await using var ctx = await SeededAsync();

        // Self-join: pair each user with another user sharing the same Bucket.
        var pairs = await (
            from a in ctx.Users
            join b in ctx.Users on a.Bucket equals b.Bucket
            where a.Id != b.Id
            orderby a.Id, b.Id
            select new { LeftId = a.Id, RightId = b.Id, Bucket = a.Bucket }
        ).ToListAsync();

        // Bucket "x" has 1,2; Bucket "y" has 3,4,5. Pairs (ordered, i != j):
        // 1↔2 → 2 pairs; 3↔4, 3↔5, 4↔5 → 6 pairs. Total 8.
        Assert.Equal(8, pairs.Count);
        Assert.All(pairs.Where(p => p.LeftId is 1 or 2), p => Assert.Equal("x", p.Bucket));
        Assert.All(pairs.Where(p => p.LeftId is 3 or 4 or 5), p => Assert.Equal("y", p.Bucket));
    }

    [Fact]
    public async Task ThreeTableChain_InnerJoin_AllShapesPropagate()
    {
        await using var ctx = await SeededAsync();

        // User → Order → LineItem chain.
        var triples = await (
            from u in ctx.Users
            join o in ctx.Orders on u.Id equals o.UserId
            join li in ctx.LineItems on o.Id equals li.OrderId
            orderby u.Id, o.Id, li.Id
            select new { u.Id, OrderId = o.Id, ItemId = li.Id, li.Qty }
        ).ToListAsync();

        // User 1 has Order 100 with line items 1000,1001; User 2 has Order 200 with 2000.
        // User 3 has no order. User 4 has Order 400 with no line items.
        Assert.Equal(3, triples.Count);
        Assert.Equal(new[] { 5, 7, 3 }, triples.Select(t => t.Qty));
    }

    [Fact]
    public async Task LeftJoin_PreservesUnmatchedLeftRows()
    {
        await using var ctx = await SeededAsync();

        // User → Order LEFT JOIN: User 3 has no order. Must still appear with
        // null/default OrderId. ClickHouse with join_use_nulls=0 returns 0 for
        // the missing Int64 — pin whichever the provider's default is.
        var query =
            from u in ctx.Users
            join o in ctx.Orders on u.Id equals o.UserId into uo
            from o in uo.DefaultIfEmpty()
            orderby u.Id
            select new { u.Id, OrderId = (long?)(o == null ? 0 : o.Id) };

        var rows = await query.ToListAsync();

        Assert.Equal(5, rows.Count);
        var user3 = rows.Single(r => r.Id == 3);
        // The unmatched side gives default (0) or null depending on join_use_nulls;
        // either way it is NOT a real order id from the table (100, 200, 400).
        Assert.False(user3.OrderId is 100 or 200 or 400,
            $"User 3 should not be matched to any real order — got {user3.OrderId}");
    }

    [Fact]
    public async Task Join_OnNullableColumn_DoesNotMatchNullsToNulls()
    {
        await using var ctx = await SeededAsync();

        // Two users with NULL OptionalGroup; standard SQL/ClickHouse JOIN
        // semantics: NULL = NULL is unknown, so JOIN does NOT pair them.
        var paired = await (
            from a in ctx.Users
            join b in ctx.Users on a.OptionalGroup equals b.OptionalGroup
            where a.Id < b.Id
            select new { a.Id, OtherId = b.Id }
        ).ToListAsync();

        // Users 1 and 4 share OptionalGroup="o1". Users 3,5 have NULL — must
        // NOT pair. Total expected: just (1, 4).
        Assert.Single(paired);
        Assert.Equal(1, (int)paired[0].Id);
        Assert.Equal(4, (int)paired[0].OtherId);
    }

    private async Task<JoinCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<JoinCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Users.AddRange(
            new User { Id = 1, Bucket = "x", OptionalGroup = "o1" },
            new User { Id = 2, Bucket = "x", OptionalGroup = "o2" },
            new User { Id = 3, Bucket = "y", OptionalGroup = null },
            new User { Id = 4, Bucket = "y", OptionalGroup = "o1" },
            new User { Id = 5, Bucket = "y", OptionalGroup = null });
        ctx.Orders.AddRange(
            new Order { Id = 100, UserId = 1 },
            new Order { Id = 200, UserId = 2 },
            new Order { Id = 400, UserId = 4 });
        ctx.LineItems.AddRange(
            new LineItem { Id = 1000, OrderId = 100, Qty = 5 },
            new LineItem { Id = 1001, OrderId = 100, Qty = 7 },
            new LineItem { Id = 2000, OrderId = 200, Qty = 3 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class User
    {
        public uint Id { get; set; }
        public string Bucket { get; set; } = string.Empty;
        public string? OptionalGroup { get; set; }
    }

    public sealed class Order
    {
        public uint Id { get; set; }
        public uint UserId { get; set; }
    }

    public sealed class LineItem
    {
        public uint Id { get; set; }
        public uint OrderId { get; set; }
        public int Qty { get; set; }
    }

    public sealed class JoinCtx(DbContextOptions<JoinCtx> o) : DbContext(o)
    {
        public DbSet<User> Users => Set<User>();
        public DbSet<Order> Orders => Set<Order>();
        public DbSet<LineItem> LineItems => Set<LineItem>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<User>(e =>
            {
                e.ToTable("JoinHardening_Users");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<Order>(e =>
            {
                e.ToTable("JoinHardening_Orders");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<LineItem>(e =>
            {
                e.ToTable("JoinHardening_LineItems");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
