using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin a self-referencing entity (tree shape). One entity with a
/// nullable foreign key to itself — typical for category trees, comment
/// threads, org charts. EF Core's relationship resolver needs to handle the
/// cycle; ClickHouse has no enforced foreign keys but the model + queries
/// must work.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SelfReferencingEntityHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SelfReferencingEntityHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task SelfRef_DdlCreatesTableWithParentIdColumn()
    {
        await using var ctx = TestContextFactory.Create<TreeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var parentIdType = await RawClickHouse.ColumnTypeAsync(Conn,
            "SelfRef_Nodes", "ParentId");
        Assert.Equal("Nullable(UInt32)", parentIdType);
    }

    [Fact]
    public async Task SelfRef_InsertTree_RoundTripsExactly()
    {
        await using var ctx = TestContextFactory.Create<TreeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // Tree: 1 (root) → 2, 3; 3 → 4.
        ctx.Nodes.AddRange(
            new TreeNode { Id = 1, ParentId = null, Name = "root" },
            new TreeNode { Id = 2, ParentId = 1,    Name = "child-a" },
            new TreeNode { Id = 3, ParentId = 1,    Name = "child-b" },
            new TreeNode { Id = 4, ParentId = 3,    Name = "grandchild" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var nodes = await ctx.Nodes.OrderBy(n => n.Id).ToListAsync();
        Assert.Equal(4, nodes.Count);
        Assert.Null(nodes[0].ParentId);
        Assert.Equal(1u, nodes[1].ParentId);
        Assert.Equal(3u, nodes[3].ParentId);
    }

    [Fact]
    public async Task SelfRef_QueryChildrenOfNode_ReturnsCorrectRows()
    {
        await using var ctx = TestContextFactory.Create<TreeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Nodes.AddRange(
            new TreeNode { Id = 1, ParentId = null, Name = "root" },
            new TreeNode { Id = 2, ParentId = 1,    Name = "a" },
            new TreeNode { Id = 3, ParentId = 1,    Name = "b" },
            new TreeNode { Id = 4, ParentId = 2,    Name = "c" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // Get all children of node 1.
        var children = await ctx.Nodes
            .Where(n => n.ParentId == 1)
            .OrderBy(n => n.Id)
            .Select(n => n.Name)
            .ToListAsync();
        Assert.Equal(new[] { "a", "b" }, children);
    }

    [Fact]
    public async Task SelfRef_RootNodes_AreThoseWithNullParentId()
    {
        await using var ctx = TestContextFactory.Create<TreeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Nodes.AddRange(
            new TreeNode { Id = 1, ParentId = null, Name = "root-1" },
            new TreeNode { Id = 2, ParentId = 1,    Name = "child" },
            new TreeNode { Id = 3, ParentId = null, Name = "root-2" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var roots = await ctx.Nodes
            .Where(n => n.ParentId == null)
            .OrderBy(n => n.Id)
            .Select(n => n.Name)
            .ToListAsync();
        Assert.Equal(new[] { "root-1", "root-2" }, roots);
    }

    public sealed class TreeNode
    {
        public uint Id { get; set; }
        public uint? ParentId { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class TreeCtx(DbContextOptions<TreeCtx> o) : DbContext(o)
    {
        public DbSet<TreeNode> Nodes => Set<TreeNode>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TreeNode>(e =>
            {
                e.ToTable("SelfRef_Nodes");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
