using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin LIKE escape behaviour when the search pattern contains
/// characters that are LIKE wildcards (<c>%</c>, <c>_</c>) or the LIKE
/// escape character (<c>\</c>). EF Core's pattern translation must escape
/// these so a user calling <c>s.Contains("50%")</c> doesn't accidentally
/// match "5099" or "5000-anything". A regression in the escape path leaks
/// the wildcard semantics into user data — a silent correctness bug.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class LikeSpecialCharsHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public LikeSpecialCharsHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Contains_PercentLiteral_MatchesOnlyPercent()
    {
        // A literal "%" must not be interpreted as the LIKE wildcard.
        await using var ctx = await SeededAsync();

        var matches = await ctx.Rows
            .Where(r => r.Text.Contains("50%"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Rows 1 and 6 contain the literal "50%". Row 4 contains "5099" which
        // would only match if % were (incorrectly) treated as a wildcard — its
        // absence from the result is the pin.
        Assert.Equal(new uint[] { 1, 6 }, matches);
        Assert.DoesNotContain(4u, matches);
    }

    [Fact]
    public async Task StartsWith_UnderscoreLiteral_MatchesOnlyUnderscore()
    {
        // A literal "_" must not match any single character.
        await using var ctx = await SeededAsync();

        var matches = await ctx.Rows
            .Where(r => r.Text.StartsWith("_pref"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Only row 2 starts with literal "_pref". Row 5 starts with "xpref"
        // which would match under wildcard interpretation of _.
        Assert.Equal(new uint[] { 2 }, matches);
    }

    [Fact]
    public async Task Contains_BackslashLiteral_MatchesOnlyBackslash()
    {
        // Backslash is LIKE's escape character. A user-supplied backslash must
        // be doubled by the provider so the inner pattern is `\\`. The result
        // must match exactly one backslash in the data.
        await using var ctx = await SeededAsync();

        var matches = await ctx.Rows
            .Where(r => r.Text.Contains("path\\to"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Row 3 has "C:\path\to\file". Pattern "path\to" matches it.
        Assert.Equal(new uint[] { 3 }, matches);
    }

    [Fact]
    public async Task Contains_MixedSpecialChars_StillFindsLiteral()
    {
        // Combination: "50%_x" — both wildcards in one search string.
        await using var ctx = await SeededAsync();

        var matches = await ctx.Rows
            .Where(r => r.Text.Contains("50%_x"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Only row 6 has the exact substring "50%_x".
        Assert.Equal(new uint[] { 6 }, matches);
    }

    [Fact]
    public async Task EndsWith_WithSpecialChars_AppliesEscape()
    {
        await using var ctx = await SeededAsync();

        var matches = await ctx.Rows
            .Where(r => r.Text.EndsWith("%end"))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Only row 7 ends with literal "%end".
        Assert.Equal(new uint[] { 7 }, matches);
    }

    private async Task<LikeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<LikeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new LikeRow { Id = 1, Text = "discount 50% applied" },
            new LikeRow { Id = 2, Text = "_prefixed key" },
            new LikeRow { Id = 3, Text = "C:\\path\\to\\file" },
            new LikeRow { Id = 4, Text = "value 5099 here" },
            new LikeRow { Id = 5, Text = "xprefixed value" },
            new LikeRow { Id = 6, Text = "literal 50%_x mark" },
            new LikeRow { Id = 7, Text = "string ending %end" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class LikeRow
    {
        public uint Id { get; set; }
        public string Text { get; set; } = string.Empty;
    }

    public sealed class LikeCtx(DbContextOptions<LikeCtx> o) : DbContext(o)
    {
        public DbSet<LikeRow> Rows => Set<LikeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<LikeRow>(e =>
            {
                e.ToTable("LikeSpecialChars_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
