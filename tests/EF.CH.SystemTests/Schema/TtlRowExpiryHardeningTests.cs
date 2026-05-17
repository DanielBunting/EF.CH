using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin that table-level <c>HasTtl</c> actually deletes expired
/// rows when OPTIMIZE runs. Existing tests pin the DDL emission; this file
/// pins the runtime effect — without this, a regression that emits the TTL
/// clause but never triggers expiry (e.g. wrong column referenced in the
/// expression) would not be caught.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class TtlRowExpiryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public TtlRowExpiryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task TableTtl_OnExpiredRows_DropsThemAfterOptimize()
    {
        await using var ctx = TestContextFactory.Create<TtlCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // Two rows in the past (> 1 day old) and two rows now. With a TTL of
        // "EventTime + INTERVAL 1 DAY", the past rows are eligible for deletion.
        var now = DateTime.UtcNow;
        ctx.Rows.AddRange(
            new TtlRow { Id = 1, EventTime = now.AddDays(-5), Label = "expired-1" },
            new TtlRow { Id = 2, EventTime = now.AddDays(-3), Label = "expired-2" },
            new TtlRow { Id = 3, EventTime = now,             Label = "fresh-1" },
            new TtlRow { Id = 4, EventTime = now.AddHours(-1), Label = "fresh-2" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // OPTIMIZE FINAL forces merges + TTL-based row deletion. Without FINAL
        // the expiry may run lazily on the next merge cycle — for a test we
        // want determinism.
        await RawClickHouse.ExecuteAsync(Conn, "OPTIMIZE TABLE \"TtlExpiry_Rows\" FINAL");
        await RawClickHouse.WaitForMutationsAsync(Conn, "TtlExpiry_Rows");

        var surviving = await ctx.Rows.OrderBy(r => r.Id).ToListAsync();

        // The "fresh" rows survive; the "expired" ones are gone.
        Assert.Equal(2, surviving.Count);
        Assert.All(surviving, r => Assert.StartsWith("fresh", r.Label));
    }

    [Fact]
    public async Task TableTtl_OnAllExpiredRows_LeavesTableEmpty()
    {
        await using var ctx = TestContextFactory.Create<TtlCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // Every row already expired.
        var past = DateTime.UtcNow.AddDays(-10);
        for (uint i = 1; i <= 10; i++)
        {
            ctx.Rows.Add(new TtlRow { Id = i, EventTime = past, Label = $"old-{i}" });
        }
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        await RawClickHouse.ExecuteAsync(Conn, "OPTIMIZE TABLE \"TtlExpiry_Rows\" FINAL");
        await RawClickHouse.WaitForMutationsAsync(Conn, "TtlExpiry_Rows");

        var remaining = await ctx.Rows.CountAsync();
        Assert.Equal(0, remaining);
    }

    [Fact]
    public async Task TableTtl_OnNoExpiredRows_LeavesAllRowsIntact()
    {
        // Sanity: when no row's TTL has elapsed, OPTIMIZE FINAL must not drop
        // anything. A regression in the TTL expression (e.g. inverted comparison)
        // would silently wipe data the user expected to keep.
        await using var ctx = TestContextFactory.Create<TtlCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var now = DateTime.UtcNow;
        for (uint i = 1; i <= 5; i++)
        {
            ctx.Rows.Add(new TtlRow { Id = i, EventTime = now, Label = $"fresh-{i}" });
        }
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        await RawClickHouse.ExecuteAsync(Conn, "OPTIMIZE TABLE \"TtlExpiry_Rows\" FINAL");

        var remaining = await ctx.Rows.CountAsync();
        Assert.Equal(5, remaining);
    }

    public sealed class TtlRow
    {
        public uint Id { get; set; }
        public DateTime EventTime { get; set; }
        public string Label { get; set; } = string.Empty;
    }

    public sealed class TtlCtx(DbContextOptions<TtlCtx> o) : DbContext(o)
    {
        public DbSet<TtlRow> Rows => Set<TtlRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TtlRow>(e =>
            {
                e.ToTable("TtlExpiry_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.EventTime).HasColumnType("DateTime");
                e.HasTtl("EventTime + INTERVAL 1 DAY");
            });
    }
}
