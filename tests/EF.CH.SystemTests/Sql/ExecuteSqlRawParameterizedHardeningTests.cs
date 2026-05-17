using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>Database.ExecuteSqlRawAsync</c> parameter substitution.
/// Companion to <see cref="FromSqlRawParameterizedHardeningTests"/> — same
/// surface area, different EF Core entry point. <c>ExecuteSqlRaw</c> is the
/// non-query path (INSERT/ALTER/etc.); <c>FromSqlRaw</c> is the query path.
/// If parameter binding is broken on FromSqlRaw the same break is likely
/// here.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ExecuteSqlRawParameterizedHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExecuteSqlRawParameterizedHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ExecuteSqlRawAsync_WithPositionalParameter_AppliesUpdate()
    {
        await using var ctx = await SeededAsync();

        var affected = await ctx.Database.ExecuteSqlRawAsync(
            "ALTER TABLE \"ExecuteSqlRaw_Rows\" UPDATE Note = {0} WHERE Id = {1}",
            "patched", 2);

        // ALTER TABLE UPDATE in ClickHouse returns 0 (no row count tracked
        // synchronously) — pin that, then verify via SELECT after settling.
        Assert.True(affected >= 0);
        await RawClickHouse.WaitForMutationsAsync(Conn, "ExecuteSqlRaw_Rows");

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal("patched", row.Note);
    }

    [Fact]
    public async Task ExecuteSqlRawAsync_WithAdversarialQuoteParameter_DoesNotInject()
    {
        await using var ctx = await SeededAsync();

        const string adversarial = "patched'; DROP TABLE \"ExecuteSqlRaw_Rows\"; --";

        // The parameter substitution should treat the adversarial string as a
        // value, not as SQL. The UPDATE either succeeds (row 1's Note becomes
        // the long string) or fails — either way the table must survive.
        try
        {
            await ctx.Database.ExecuteSqlRawAsync(
                "ALTER TABLE \"ExecuteSqlRaw_Rows\" UPDATE Note = {0} WHERE Id = {1}",
                adversarial, 1);
        }
        catch
        {
            // Failure is acceptable; injection is not.
        }

        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "ExecuteSqlRaw_Rows"));
    }

    [Fact]
    public async Task ExecuteSqlRawAsync_WithoutParameters_StillExecutes()
    {
        // Baseline: a parameter-free raw query works. This isolates whether
        // the parameter substitution path is broken vs the entire ExecuteSqlRaw
        // path.
        await using var ctx = await SeededAsync();

        var affected = await ctx.Database.ExecuteSqlRawAsync(
            "ALTER TABLE \"ExecuteSqlRaw_Rows\" UPDATE Note = 'static' WHERE Id = 3");
        Assert.True(affected >= 0);
        await RawClickHouse.WaitForMutationsAsync(Conn, "ExecuteSqlRaw_Rows");

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal("static", row.Note);
    }

    private async Task<EsCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EsCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new EsRow { Id = 1, Note = "one" },
            new EsRow { Id = 2, Note = "two" },
            new EsRow { Id = 3, Note = "three" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class EsRow
    {
        public uint Id { get; set; }
        public string Note { get; set; } = string.Empty;
    }

    public sealed class EsCtx(DbContextOptions<EsCtx> o) : DbContext(o)
    {
        public DbSet<EsRow> Rows => Set<EsRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EsRow>(e =>
            {
                e.ToTable("ExecuteSqlRaw_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
