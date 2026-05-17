using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin <c>AddDbContextPool</c> behaviour with EF.CH. Pooling reuses
/// <see cref="DbContext"/> instances rather than constructing them per scope;
/// providers must keep their internal state pool-safe (no per-request data
/// leaking across scopes, no caching of stale settings, etc.).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DbContextPoolHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DbContextPoolHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task PooledContext_ResolvesAndExecutesQuery()
    {
        // Sanity: pooling is wired up and a single resolved context works.
        var services = new ServiceCollection();
        services.AddDbContextPool<PoolCtx>(o => o.UseClickHouse(Conn));
        await using var sp = services.BuildServiceProvider();

        await using (var scope = sp.CreateAsyncScope())
        {
            var ctx = scope.ServiceProvider.GetRequiredService<PoolCtx>();
            await ctx.Database.EnsureDeletedAsync();
            await ctx.Database.EnsureCreatedAsync();
            ctx.Rows.Add(new PoolRow { Id = 1, Name = "pooled" });
            await ctx.SaveChangesAsync();
        }

        await using var verifyScope = sp.CreateAsyncScope();
        var verify = verifyScope.ServiceProvider.GetRequiredService<PoolCtx>();
        var n = await verify.Rows.CountAsync();
        Assert.Equal(1, n);
    }

    [Fact]
    public async Task PooledContext_AcrossManyScopes_ReusesInstancesCleanly()
    {
        var services = new ServiceCollection();
        services.AddDbContextPool<PoolCtx>(o => o.UseClickHouse(Conn));
        await using var sp = services.BuildServiceProvider();

        // First scope: seed.
        await using (var scope = sp.CreateAsyncScope())
        {
            var ctx = scope.ServiceProvider.GetRequiredService<PoolCtx>();
            await ctx.Database.EnsureDeletedAsync();
            await ctx.Database.EnsureCreatedAsync();
        }

        // 32 sequential scopes — each adds a row. The pool must return a
        // clean DbContext each time (no leftover ChangeTracker state from
        // the previous request).
        for (uint i = 1; i <= 32; i++)
        {
            await using var scope = sp.CreateAsyncScope();
            var ctx = scope.ServiceProvider.GetRequiredService<PoolCtx>();
            ctx.Rows.Add(new PoolRow { Id = i, Name = $"row-{i}" });
            await ctx.SaveChangesAsync();
        }

        await using var verifyScope = sp.CreateAsyncScope();
        var verify = verifyScope.ServiceProvider.GetRequiredService<PoolCtx>();
        var n = await verify.Rows.CountAsync();
        Assert.Equal(32, n);
    }

    [Fact]
    public async Task PooledContext_ParallelScopes_IsolateChangeTracker()
    {
        // Parallel scopes from a pool must not share ChangeTracker state.
        // Run 16 parallel inserts; the pool can return the same backing
        // instance across scopes serially, but never concurrently.
        var services = new ServiceCollection();
        services.AddDbContextPool<PoolCtx>(o => o.UseClickHouse(Conn));
        await using var sp = services.BuildServiceProvider();

        await using (var scope = sp.CreateAsyncScope())
        {
            var ctx = scope.ServiceProvider.GetRequiredService<PoolCtx>();
            await ctx.Database.EnsureDeletedAsync();
            await ctx.Database.EnsureCreatedAsync();
        }

        await Parallel.ForEachAsync(
            Enumerable.Range(1, 16),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (i, ct) =>
            {
                await using var scope = sp.CreateAsyncScope();
                var ctx = scope.ServiceProvider.GetRequiredService<PoolCtx>();
                ctx.Rows.Add(new PoolRow { Id = (uint)i, Name = $"par-{i}" });
                await ctx.SaveChangesAsync(ct);
            });

        await using var verifyScope = sp.CreateAsyncScope();
        var verify = verifyScope.ServiceProvider.GetRequiredService<PoolCtx>();
        var n = await verify.Rows.CountAsync();
        Assert.Equal(16, n);
    }

    public sealed class PoolRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class PoolCtx(DbContextOptions<PoolCtx> o) : DbContext(o)
    {
        public DbSet<PoolRow> Rows => Set<PoolRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<PoolRow>(e =>
            {
                e.ToTable("DbContextPool_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
