using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin that two <see cref="DbContext"/> instances racing on
/// <c>EnsureCreatedAsync</c> against the same database do not corrupt state,
/// duplicate tables, or throw. <c>EnsureCreatedAsync</c> is the standard
/// "first-run" pattern for startup-time provisioning; if two replicas of a
/// service start at the same time they will both call it. The provider must
/// either serialise internally or rely on ClickHouse's idempotent
/// <c>CREATE TABLE IF NOT EXISTS</c> semantics.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ConcurrentEnsureCreatedHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ConcurrentEnsureCreatedHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task TwoContexts_RaceOnEnsureCreated_NeitherThrows_TablesPresent()
    {
        // Drop first so both contexts see a fresh DB.
        await using (var pre = TestContextFactory.Create<Ctx>(Conn))
        {
            await pre.Database.EnsureDeletedAsync();
        }

        var exceptions = new System.Collections.Concurrent.ConcurrentBag<Exception>();

        await Task.WhenAll(
            CreateAsync(),
            CreateAsync(),
            CreateAsync(),
            CreateAsync());

        Assert.Empty(exceptions);

        // After the race settles, exactly the two expected tables must exist.
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "ConcurrentEnsureCreated_A"));
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "ConcurrentEnsureCreated_B"));

        async Task CreateAsync()
        {
            try
            {
                await using var ctx = TestContextFactory.Create<Ctx>(Conn);
                await ctx.Database.EnsureCreatedAsync();
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
        }
    }

    [Fact]
    public async Task RepeatedEnsureCreated_OnSameContext_IsIdempotent()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();

        // Calling EnsureCreatedAsync four times back-to-back must not throw or
        // create duplicate tables.
        for (var i = 0; i < 4; i++)
        {
            await ctx.Database.EnsureCreatedAsync();
        }

        var aCount = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'ConcurrentEnsureCreated_A'");
        Assert.Equal(1UL, aCount);
    }

    [Fact]
    public async Task EnsureCreated_AfterEnsureDeleted_RecreatesTables()
    {
        // Pin the create→delete→create cycle: after deletion the next create
        // call must put the tables back. A regression that cached the
        // "already created" state in the provider would silently leave the DB
        // empty.
        //
        // We cannot probe the post-delete state via TableExistsAsync because
        // EnsureDeleted drops the entire database, and `currentDatabase()` in
        // the probe SQL evaluates against a database that no longer exists
        // (server returns UNKNOWN_DATABASE). The cycle is still pinned: the
        // post-recreate state must show both tables.
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureCreatedAsync();
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "ConcurrentEnsureCreated_A"));
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "ConcurrentEnsureCreated_B"));
    }

    public sealed class EntityA
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class EntityB
    {
        public uint Id { get; set; }
        public int Value { get; set; }
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<EntityA> A => Set<EntityA>();
        public DbSet<EntityB> B => Set<EntityB>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<EntityA>(e =>
            {
                e.ToTable("ConcurrentEnsureCreated_A");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<EntityB>(e =>
            {
                e.ToTable("ConcurrentEnsureCreated_B");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
