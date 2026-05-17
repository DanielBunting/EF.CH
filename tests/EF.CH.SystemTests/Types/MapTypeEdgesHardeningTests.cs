using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin Map(String, Int64) edge cases that historically expose
/// type-mapper bugs:
/// <list type="bullet">
///   <item>Empty map — distinct from "null" — round-trips as empty.</item>
///   <item>Key with embedded space / special chars.</item>
///   <item>Unicode key (multi-byte).</item>
///   <item>Single very-large value.</item>
///   <item>Many small entries (1000 keys) — stress the serialiser.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MapTypeEdgesHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MapTypeEdgesHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EmptyMap_RoundTripsAsEmpty_NotNull()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.NotNull(row.Attributes);
        Assert.Empty(row.Attributes);
    }

    [Fact]
    public async Task KeyWithSpace_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(42L, row.Attributes["with space"]);
        Assert.Equal(7L, row.Attributes["nospace"]);
    }

    [Fact]
    public async Task UnicodeKey_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal(100L, row.Attributes["键"]);
        Assert.Equal(200L, row.Attributes["🔑"]);
    }

    [Fact]
    public async Task LargeValue_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 4);
        Assert.Equal(long.MaxValue, row.Attributes["max"]);
        Assert.Equal(long.MinValue, row.Attributes["min"]);
    }

    [Fact]
    public async Task ManyEntries_OneThousand_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 5);
        Assert.Equal(1000, row.Attributes.Count);
        Assert.Equal(0L, row.Attributes["k0"]);
        Assert.Equal(999L, row.Attributes["k999"]);
        Assert.Equal(500L, row.Attributes["k500"]);
    }

    private async Task<MapCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MapCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var thousand = new Dictionary<string, long>(1000);
        for (var i = 0; i < 1000; i++) thousand[$"k{i}"] = i;

        ctx.Rows.AddRange(
            new MapRow { Id = 1, Attributes = new() },
            new MapRow { Id = 2, Attributes = new() { ["with space"] = 42, ["nospace"] = 7 } },
            new MapRow { Id = 3, Attributes = new() { ["键"] = 100, ["🔑"] = 200 } },
            new MapRow { Id = 4, Attributes = new() { ["max"] = long.MaxValue, ["min"] = long.MinValue } },
            new MapRow { Id = 5, Attributes = thousand });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MapRow
    {
        public uint Id { get; set; }
        public Dictionary<string, long> Attributes { get; set; } = new();
    }

    public sealed class MapCtx(DbContextOptions<MapCtx> o) : DbContext(o)
    {
        public DbSet<MapRow> Rows => Set<MapRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MapRow>(e =>
            {
                e.ToTable("MapTypeEdges_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Attributes).HasColumnType("Map(String, Int64)");
            });
    }
}
