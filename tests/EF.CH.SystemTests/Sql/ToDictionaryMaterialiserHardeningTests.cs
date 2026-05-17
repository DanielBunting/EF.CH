using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>ToDictionaryAsync</c> materialiser. The query results
/// can be projected directly into a <see cref="Dictionary{TKey, TValue}"/>;
/// the row shaper must handle this without a separate ToList intermediate.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ToDictionaryMaterialiserHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ToDictionaryMaterialiserHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ToDictionaryAsync_KeyAndElementSelectors_ReturnsDict()
    {
        await using var ctx = await SeededAsync();

        var dict = await ctx.Rows.ToDictionaryAsync(r => r.Id, r => r.Name);

        Assert.Equal(5, dict.Count);
        Assert.Equal("alpha", dict[1]);
        Assert.Equal("epsilon", dict[5]);
    }

    [Fact]
    public async Task ToDictionaryAsync_KeyOnly_ValuesAreEntities()
    {
        await using var ctx = await SeededAsync();

        var byId = await ctx.Rows.ToDictionaryAsync(r => r.Id);

        Assert.Equal(5, byId.Count);
        Assert.Equal("alpha", byId[1].Name);
        Assert.Equal(50, byId[5].Score);
    }

    [Fact]
    public async Task ToDictionaryAsync_AfterWhereFilter_ReturnsFilteredDict()
    {
        await using var ctx = await SeededAsync();

        var hi = await ctx.Rows
            .Where(r => r.Score >= 30)
            .ToDictionaryAsync(r => r.Id, r => r.Name);

        // Rows 3, 4, 5 have Score >= 30.
        Assert.Equal(3, hi.Count);
        Assert.False(hi.ContainsKey(1u));
        Assert.True(hi.ContainsKey(3u));
    }

    [Fact]
    public async Task ToDictionaryAsync_OnEmptyResult_ReturnsEmptyDict()
    {
        await using var ctx = await SeededAsync();

        var none = await ctx.Rows.Where(r => r.Score > 9999).ToDictionaryAsync(r => r.Id, r => r.Name);

        Assert.Empty(none);
    }

    private async Task<TdCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<TdCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new TdRow { Id = 1, Name = "alpha",   Score = 10 },
            new TdRow { Id = 2, Name = "beta",    Score = 20 },
            new TdRow { Id = 3, Name = "gamma",   Score = 30 },
            new TdRow { Id = 4, Name = "delta",   Score = 40 },
            new TdRow { Id = 5, Name = "epsilon", Score = 50 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class TdRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public int Score { get; set; }
    }

    public sealed class TdCtx(DbContextOptions<TdCtx> o) : DbContext(o)
    {
        public DbSet<TdRow> Rows => Set<TdRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TdRow>(e =>
            {
                e.ToTable("ToDictionaryMaterialiser_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
