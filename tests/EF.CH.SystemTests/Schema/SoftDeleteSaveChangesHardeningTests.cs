using EF.CH.Extensions;
using EF.CH.Infrastructure;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin the documented contract that EF.CH refuses row-level UPDATE
/// via <c>SaveChanges</c>. ClickHouse implements UPDATE via expensive ALTER
/// TABLE … UPDATE mutations; the provider deliberately throws
/// <c>ClickHouseUnsupportedOperationException</c> so users adopt the
/// ReplacingMergeTree / INSERT-and-merge pattern instead.
/// This file pins:
/// <list type="bullet">
///   <item>Mutating a tracked entity + SaveChanges throws the typed exception with a clear message.</item>
///   <item>The exception identifies the table.</item>
///   <item><c>ExecuteUpdateAsync</c> (the explicit bulk-update path) works for the same scenario.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SoftDeleteSaveChangesHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SoftDeleteSaveChangesHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task TrackedEntityUpdate_SaveChanges_ThrowsClickHouseUnsupportedOperationException()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        row.IsDeleted = true;

        var ex = await Assert.ThrowsAsync<ClickHouseUnsupportedOperationException>(() =>
            ctx.SaveChangesAsync());

        Assert.Contains("efficient row-level UPDATE", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("SoftDelete_Rows", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExecuteUpdateAsync_SoftDeleteRow_AppliesViaAlterUpdate()
    {
        // The supported path: ExecuteUpdate translates to ALTER TABLE UPDATE
        // explicitly. After it runs and the mutation settles, the soft-delete
        // filter excludes the affected row.
        await using var ctx = await SeededAsync();

        await ctx.Rows
            .Where(r => r.Id == 2)
            .ExecuteUpdateAsync(s => s.SetProperty(r => r.IsDeleted, true));

        await RawClickHouse.WaitForMutationsAsync(Conn, "SoftDelete_Rows");
        ctx.ChangeTracker.Clear();

        var visible = await ctx.Rows.OrderBy(r => r.Id).Select(r => r.Id).ToListAsync();
        Assert.DoesNotContain(2u, visible);

        var soft = await ctx.Rows.IgnoreQueryFilters().SingleAsync(r => r.Id == 2);
        Assert.True(soft.IsDeleted);
    }

    [Fact]
    public async Task DeleteEntity_SaveChanges_ThrowsSimilarUnsupportedOperation()
    {
        // Hard-delete via Remove + SaveChanges shares the same code path —
        // pin that it also throws the typed exception (not a silent no-op).
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        ctx.Rows.Remove(row);

        await Assert.ThrowsAsync<ClickHouseUnsupportedOperationException>(() =>
            ctx.SaveChangesAsync());
    }

    private async Task<SdCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<SdCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new SdRow { Id = 1, Name = "a", IsDeleted = false },
            new SdRow { Id = 2, Name = "b", IsDeleted = false },
            new SdRow { Id = 3, Name = "c", IsDeleted = false },
            new SdRow { Id = 4, Name = "d", IsDeleted = false });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class SdRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public bool IsDeleted { get; set; }
    }

    public sealed class SdCtx(DbContextOptions<SdCtx> o) : DbContext(o)
    {
        public DbSet<SdRow> Rows => Set<SdRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<SdRow>(e =>
            {
                e.ToTable("SoftDelete_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.HasQueryFilter(r => !r.IsDeleted);
            });
    }
}
