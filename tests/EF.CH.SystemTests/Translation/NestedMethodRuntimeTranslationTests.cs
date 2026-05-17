using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Translation;

/// <summary>
/// Pins <c>ClickHouseNestedMethodTranslator</c> runtime translations
/// (<c>Enumerable.Any</c>, <c>Enumerable.Count</c>, member <c>.Count</c>) over
/// a regular MergeTree table. The existing
/// <c>MvNestedMethodCallTests</c> is named similarly but covers a different
/// translator (method composition inside MV selectors) — runtime LINQ
/// translation of nested-collection methods over a normal DbSet has no
/// dedicated coverage today, so a regression in the
/// <c>"notEmpty"</c> / <c>"length"</c> emission path would slip through.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NestedMethodRuntimeTranslationTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NestedMethodRuntimeTranslationTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EnumerableAny_OnNestedCollection_TranslatesToNotEmpty()
    {
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Where(r => r.Players.Any()).ToQueryString();
        Assert.Contains("notEmpty(", sql);
        Assert.Contains("Players.Name", sql);

        // Live execution check: only rows with at least one player are returned.
        var rows = await ctx.Rows.Where(r => r.Players.Any()).OrderBy(r => r.Id).ToListAsync();
        Assert.Equal(2, rows.Count);
        Assert.DoesNotContain(rows, r => r.Id == 2); // row 2 has no players
    }

    [Fact]
    public async Task EnumerableCount_OnNestedCollection_TranslatesToLength()
    {
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Where(r => r.Players.Count() > 1).ToQueryString();
        Assert.Contains("length(", sql);
        Assert.Contains("Players.Name", sql);

        var rows = await ctx.Rows.Where(r => r.Players.Count() > 1).ToListAsync();
        Assert.Single(rows);
        Assert.Equal(1u, rows[0].Id);
    }

    [Fact]
    public async Task MemberCount_OnNestedCollection_TranslatesToLength()
    {
        // The `.Count` property on a List<T> reaches a different code path than
        // Enumerable.Count(). Pinning both keeps the translator's two arms in
        // sync.
        await using var ctx = await SeededAsync();

        var sql = ctx.Rows.Select(r => new { r.Id, N = r.Players.Count }).ToQueryString();
        Assert.Contains("length(", sql);

        var rows = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => new { r.Id, N = r.Players.Count })
            .ToListAsync();
        Assert.Equal(3, rows.Count);
        Assert.Equal(2, rows[0].N);
        Assert.Equal(0, rows[1].N);
        Assert.Equal(1, rows[2].N);
    }

    private async Task<NestedRuntimeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<NestedRuntimeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new Row
            {
                Id = 1,
                Players = new()
                {
                    new Player { Name = "alice", Score = 10 },
                    new Player { Name = "bob", Score = 20 },
                },
            },
            new Row { Id = 2, Players = new() }, // empty: drives the notEmpty branch
            new Row
            {
                Id = 3,
                Players = new() { new Player { Name = "charlie", Score = 30 } },
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class Player
    {
        public string Name { get; set; } = string.Empty;
        public uint Score { get; set; }
    }

    public sealed class Row
    {
        public ulong Id { get; set; }
        public List<Player> Players { get; set; } = new();
    }

    public sealed class NestedRuntimeCtx(DbContextOptions<NestedRuntimeCtx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("NestedRuntimeRows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.HasNested<Row, Player>(x => x.Players);
            });
    }
}
