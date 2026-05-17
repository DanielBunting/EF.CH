using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin <c>FromSqlRaw</c> with parameters. The provider must
/// substitute parameter placeholders safely so users can't accidentally
/// trigger SQL injection by user-supplied values. Both positional
/// (<c>{0}</c>) and interpolated (via <c>FromSql</c> / <c>$"..."</c>)
/// patterns route through the parameterisation pipeline; pin that values
/// containing quotes or wildcards are escaped, not concatenated.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class FromSqlRawParameterizedHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public FromSqlRawParameterizedHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task FromSqlRaw_WithPositionalParameter_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .FromSqlRaw("SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Name = {0}", "alpha")
            .ToListAsync();

        Assert.Single(rows);
        Assert.Equal("alpha", rows[0].Name);
    }

    [Fact]
    public async Task FromSqlRaw_WithAdversarialQuoteInParameter_DoesNotInject()
    {
        // Classic injection vector: pass a value containing a quote and a
        // statement terminator. With proper parameterisation the user gets
        // zero rows (no row whose Name literally equals that long string).
        await using var ctx = await SeededAsync();

        const string adversarial = "alpha'; DROP TABLE \"FromSqlRaw_Rows\"; --";

        var rows = await ctx.Rows
            .FromSqlRaw("SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Name = {0}", adversarial)
            .ToListAsync();
        Assert.Empty(rows);

        // Critical pin: the table still exists after the adversarial query.
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "FromSqlRaw_Rows"));
    }

    [Fact]
    public async Task FromSqlRaw_WithMultipleParameters_AllSubstituted()
    {
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .FromSqlRaw(
                "SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Id >= {0} AND Id <= {1}",
                2u, 3u)
            .OrderBy(r => r.Id)
            .ToListAsync();

        Assert.Equal(2, rows.Count);
        Assert.Equal("beta", rows[0].Name);
        Assert.Equal("gamma", rows[1].Name);
    }

    [Fact]
    public async Task FromSql_Interpolated_RoutesThroughParameterisation()
    {
        // EF.Functions / FromSql with $"..." interpolation must use parameter
        // binding under the hood, not string concatenation.
        await using var ctx = await SeededAsync();

        var name = "alpha";
        var rows = await ctx.Rows
            .FromSql($"SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Name = {name}")
            .ToListAsync();

        Assert.Single(rows);
        Assert.Equal("alpha", rows[0].Name);
    }

    [Fact]
    public async Task FromSqlRaw_ValueContainingParameterNameText_TreatedAsValueOnly()
    {
        // The placeholder rewriter must not confuse a *value* that happens to
        // contain "p0" with the parameter slot in the SQL. A regex-style rewrite
        // could match `p0` inside the parameter's bound string and produce a
        // malformed query, leak the value into the SQL, or fall through to
        // injection. Pin that the parameter is bound as a value and ClickHouse
        // sees the raw text.
        await using var ctx = await SeededAsync();

        // Seed an extra row whose Name literally contains "p0".
        ctx.Rows.Add(new RawRow { Id = 99, Name = "needle p0 in haystack" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var rows = await ctx.Rows
            .FromSqlRaw(
                "SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Name = {0}",
                "needle p0 in haystack")
            .ToListAsync();

        Assert.Single(rows);
        Assert.Equal(99u, rows[0].Id);
        Assert.Equal("needle p0 in haystack", rows[0].Name);
    }

    [Fact]
    public async Task FromSqlRaw_WithCommentMentioningParam_StillBindsCorrectly()
    {
        // A SQL comment that incidentally mentions `p0` must not interfere with
        // the rewrite of the actual `p0` reference outside the comment.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .FromSqlRaw(
                "/* selecting by p0 */ SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Name = {0}",
                "beta")
            .ToListAsync();

        Assert.Single(rows);
        Assert.Equal("beta", rows[0].Name);
    }

    [Fact]
    public async Task FromSqlRaw_FollowedByLinqComposition_RewriteStillApplies()
    {
        // Composable path: FromSqlRaw → Where → OrderBy. EF Core may emit a
        // wrapping SELECT around the raw SQL; the rewriter must still find and
        // type the inner parameter regardless of where it ends up.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .FromSqlRaw("SELECT Id, Name FROM \"FromSqlRaw_Rows\" WHERE Id >= {0}", 2u)
            .OrderByDescending(r => r.Id)
            .Take(2)
            .ToListAsync();

        Assert.Equal(2, rows.Count);
        Assert.Equal(4u, rows[0].Id);
        Assert.Equal(3u, rows[1].Id);
    }

    private async Task<RawCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<RawCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new RawRow { Id = 1, Name = "alpha" },
            new RawRow { Id = 2, Name = "beta" },
            new RawRow { Id = 3, Name = "gamma" },
            new RawRow { Id = 4, Name = "delta" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class RawRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class RawCtx(DbContextOptions<RawCtx> o) : DbContext(o)
    {
        public DbSet<RawRow> Rows => Set<RawRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RawRow>(e =>
            {
                e.ToTable("FromSqlRaw_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
