using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>string.IsNullOrEmpty</c> and
/// <c>string.IsNullOrWhiteSpace</c> translation. These should both fold to
/// server-side conditions; if either falls back to client-side evaluation
/// the query would either pull every row to the client or throw with
/// "could not be translated".
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class StringNullCheckHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public StringNullCheckHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task IsNullOrEmpty_OnNullableColumn_MatchesNullAndEmpty()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => string.IsNullOrEmpty(r.Text))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Seed: row1=null, row2="", row3=" ", row4="abc", row5="\t" → IsNullOrEmpty
        // hits null and empty only (rows 1 and 2).
        Assert.Equal(new uint[] { 1, 2 }, ids);
    }

    [Fact]
    public async Task IsNullOrWhiteSpace_OnNullableColumn_AlsoMatchesWhitespace()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => string.IsNullOrWhiteSpace(r.Text))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // IsNullOrWhiteSpace hits null, empty, and whitespace-only (rows 1, 2, 3, 5).
        Assert.Equal(new uint[] { 1, 2, 3, 5 }, ids);
    }

    [Fact]
    public async Task NegatedIsNullOrEmpty_ReturnsAllNonEmpty()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => !string.IsNullOrEmpty(r.Text))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Inverse: rows 3 (" "), 4 ("abc"), 5 ("\t").
        Assert.Equal(new uint[] { 3, 4, 5 }, ids);
    }

    [Fact]
    public async Task IsNullOrEmpty_InProjection_ReturnsBooleanColumn()
    {
        // Use it in projection rather than WHERE — the translator must produce
        // a boolean expression that survives projection.
        await using var ctx = await SeededAsync();

        var flags = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => string.IsNullOrEmpty(r.Text))
            .ToListAsync();

        Assert.Equal(new[] { true, true, false, false, false }, flags);
    }

    private async Task<SnCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<SnCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new SnRow { Id = 1, Text = null },
            new SnRow { Id = 2, Text = "" },
            new SnRow { Id = 3, Text = " " },
            new SnRow { Id = 4, Text = "abc" },
            new SnRow { Id = 5, Text = "\t" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class SnRow
    {
        public uint Id { get; set; }
        public string? Text { get; set; }
    }

    public sealed class SnCtx(DbContextOptions<SnCtx> o) : DbContext(o)
    {
        public DbSet<SnRow> Rows => Set<SnRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<SnRow>(e =>
            {
                e.ToTable("StringNullCheck_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
