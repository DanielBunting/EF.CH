using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>Microsoft.EntityFrameworkCore.EF.Functions.Like</c> — the explicit LIKE entry point.
/// Unlike <c>string.Contains/StartsWith/EndsWith</c> which the translator
/// auto-escapes (see <see cref="LikeSpecialCharsHardeningTests"/>),
/// <c>Microsoft.EntityFrameworkCore.EF.Functions.Like</c> passes the pattern through verbatim with no
/// client-side escaping. Pin both that the pattern reaches ClickHouse intact
/// and that the wildcards work.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EfFunctionsLikeHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EfFunctionsLikeHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EfLike_PercentWildcard_MatchesPrefixSuffix()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => Microsoft.EntityFrameworkCore.EF.Functions.Like(r.Text, "prefix-%"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Rows starting with "prefix-": 1, 2.
        Assert.Equal(new uint[] { 1, 2 }, ids);
    }

    [Fact]
    public async Task EfLike_UnderscoreWildcard_MatchesSingleChar()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => Microsoft.EntityFrameworkCore.EF.Functions.Like(r.Text, "ab_de"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Match ab + any single char + de. "abcde" (row 3) matches; "abxde" (row 4) matches.
        // "abbcde" (row 5) does NOT (two chars between).
        Assert.Equal(new uint[] { 3, 4 }, ids);
    }

    [Fact]
    public async Task EfLike_ExactMatchPattern_NoWildcards()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => Microsoft.EntityFrameworkCore.EF.Functions.Like(r.Text, "exact-only"))
            .Select(r => r.Id)
            .ToListAsync();

        // Only row 6 has Text = "exact-only".
        Assert.Equal(new uint[] { 6 }, ids);
    }

    [Fact]
    public async Task EfLike_NegatedThroughNot_ExcludesMatches()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => !Microsoft.EntityFrameworkCore.EF.Functions.Like(r.Text, "prefix-%"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Rows NOT starting with "prefix-": 3, 4, 5, 6.
        Assert.Equal(new uint[] { 3, 4, 5, 6 }, ids);
    }

    private async Task<EfLikeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EfLikeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new EfLikeRow { Id = 1, Text = "prefix-one" },
            new EfLikeRow { Id = 2, Text = "prefix-two" },
            new EfLikeRow { Id = 3, Text = "abcde" },
            new EfLikeRow { Id = 4, Text = "abxde" },
            new EfLikeRow { Id = 5, Text = "abbcde" },
            new EfLikeRow { Id = 6, Text = "exact-only" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class EfLikeRow
    {
        public uint Id { get; set; }
        public string Text { get; set; } = string.Empty;
    }

    public sealed class EfLikeCtx(DbContextOptions<EfLikeCtx> o) : DbContext(o)
    {
        public DbSet<EfLikeRow> Rows => Set<EfLikeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EfLikeRow>(e =>
            {
                e.ToTable("EfFunctionsLike_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
