using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.QueryOperators;

/// <summary>
/// Live-execution coverage for the 3-, 4-, and 5-array ARRAY JOIN builder forms.
/// The existing <see cref="ArrayJoinTests"/> facts cover the 1- and 2-array forms only;
/// the higher arities are wired in <c>ClickHouseArrayJoinExtensions</c> +
/// <c>ArrayJoinBuilder</c> but never executed against ClickHouse in the test suite,
/// so a regression in their builder/translator wiring would slip through.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class ArrayJoinArityMatrixTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ArrayJoinArityMatrixTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    private async Task<Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new Row
            {
                Id = 1,
                Tags = new[] { "a", "b", "c" },
                Counts = new[] { 1, 2, 3 },
                Sizes = new[] { 10, 20, 30 },
                Weights = new[] { 1.5, 2.5, 3.5 },
                Flags = new[] { true, false, true },
            },
            new Row
            {
                Id = 2,
                Tags = new[] { "x", "y" },
                Counts = new[] { 99, 100 },
                Sizes = new[] { 100, 200 },
                Weights = new[] { 9.5, 10.5 },
                Flags = new[] { false, true },
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    [Fact]
    public async Task ArrayJoin_ThreeArrays_PositionalPairing()
    {
        await using var ctx = await SeededAsync();
        var rows = await ctx.Rows
            .Where(r => r.Id == 1)
            .ArrayJoin()
                .Of(r => r.Tags)
                .Of(r => r.Counts)
                .Of(r => r.Sizes)
                .Select((r, t, c, s) => new { r.Id, Tag = t, Count = c, Size = s })
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Contains(rows, r => r.Tag == "a" && r.Count == 1 && r.Size == 10);
        Assert.Contains(rows, r => r.Tag == "b" && r.Count == 2 && r.Size == 20);
        Assert.Contains(rows, r => r.Tag == "c" && r.Count == 3 && r.Size == 30);
    }

    [Fact]
    public async Task ArrayJoin_FourArrays_PositionalPairing()
    {
        await using var ctx = await SeededAsync();
        var rows = await ctx.Rows
            .Where(r => r.Id == 2)
            .ArrayJoin()
                .Of(r => r.Tags)
                .Of(r => r.Counts)
                .Of(r => r.Sizes)
                .Of(r => r.Weights)
                .Select((r, t, c, s, w) => new { r.Id, Tag = t, Count = c, Size = s, Weight = w })
            .ToListAsync();

        Assert.Equal(2, rows.Count);
        Assert.Contains(rows, r => r.Tag == "x" && r.Count == 99 && r.Size == 100 && r.Weight == 9.5);
        Assert.Contains(rows, r => r.Tag == "y" && r.Count == 100 && r.Size == 200 && r.Weight == 10.5);
    }

    [Fact]
    public async Task ArrayJoin_FiveArrays_PositionalPairing()
    {
        await using var ctx = await SeededAsync();
        var rows = await ctx.Rows
            .Where(r => r.Id == 1)
            .ArrayJoin()
                .Of(r => r.Tags)
                .Of(r => r.Counts)
                .Of(r => r.Sizes)
                .Of(r => r.Weights)
                .Of(r => r.Flags)
                .Select((r, t, c, s, w, f) => new { r.Id, Tag = t, Count = c, Size = s, Weight = w, Flag = f })
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Contains(rows, r => r.Tag == "a" && r.Count == 1 && r.Flag == true);
        Assert.Contains(rows, r => r.Tag == "b" && r.Count == 2 && r.Flag == false);
        Assert.Contains(rows, r => r.Tag == "c" && r.Count == 3 && r.Flag == true);
    }

    [Fact]
    public void LeftArrayJoin_ThreeArrays_ThrowsNotSupported()
    {
        // Pin the explicit guard in ArrayJoinBuilder.cs:91-93: LEFT ARRAY JOIN with
        // 3+ arrays throws at Select(). Catching this here means a future quiet removal
        // of the guard (without translator support) shows up as a test failure rather
        // than a runtime regression.
        var ctx = TestContextFactory.Create<Ctx>(Conn);

        Assert.Throws<NotSupportedException>(() =>
            ctx.Rows
                .ArrayJoin(left: true)
                    .Of(r => r.Tags)
                    .Of(r => r.Counts)
                    .Of(r => r.Sizes)
                    .Select((r, t, c, s) => new { r.Id, Tag = t, Count = c, Size = s }));
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public string[] Tags { get; set; } = Array.Empty<string>();
        public int[] Counts { get; set; } = Array.Empty<int>();
        public int[] Sizes { get; set; } = Array.Empty<int>();
        public double[] Weights { get; set; } = Array.Empty<double>();
        public bool[] Flags { get; set; } = Array.Empty<bool>();
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("ArrayJoinArityMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
