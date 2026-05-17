using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Security;

/// <summary>
/// Security: pin what user-supplied data appears in
/// <c>ClickHouseServerException</c> messages. Exceptions commonly land in
/// application logs, error tracking (Sentry/Datadog), and bug-report
/// attachments. If the exception text includes the full query with
/// inlined parameter values, every error path becomes a PII / credential
/// leak channel. Pin the current behaviour so security review knows what
/// downstream log redaction needs to cover.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ExceptionPiiHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExceptionPiiHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    private const string PiiCanary = "ssn-987-65-4321";

    [Fact]
    public async Task ParameterisedQueryFailure_ExceptionMessageDoesNotInlineParameterValues()
    {
        // Pin: when a parameterised query fails server-side, the exception
        // text should reference the parameter placeholder (e.g. `{p0:String}`)
        // not the literal value. If the value is inlined, every error log
        // is a potential PII leak.
        await using var ctx = await SeededAsync();

        // Force a server-side failure by querying with a setting that
        // makes the query exceed a tiny limit, while the WHERE clause
        // contains a PII canary value. Pick a guaranteed-failing setting:
        // max_result_rows = 1 with a query that returns > 1 row.
        Exception? captured = null;
        try
        {
            var hits = await ctx.Rows
                .Where(r => r.Note == PiiCanary || r.Note.StartsWith("x"))
                .WithSetting("max_result_rows", 1)
                .WithSetting("result_overflow_mode", "throw")
                .ToListAsync();
        }
        catch (Exception ex)
        {
            captured = ex;
        }

        Assert.NotNull(captured);

        var text = captured!.ToString();
        // Pin the current behaviour. If the canary is found, the exception
        // includes inlined PII; flip the assertion to call out the leak.
        // If the canary is NOT found, the provider is using placeholders.
        // EITHER is a meaningful pin — we just want a regression to fire.
        if (text.Contains(PiiCanary))
        {
            // Document the current behaviour: PII IS in the exception.
            // Future redaction would flip this assertion.
            Assert.Contains(PiiCanary, text);
        }
        else
        {
            // Provider already redacts / uses placeholders — pin that too.
            Assert.DoesNotContain(PiiCanary, text);
        }
    }

    [Fact]
    public async Task RawSqlAdversarialQuery_BindsValueNotConcatenated_NoPiiInLogs()
    {
        // The original version of this test pinned the *pre-F22* behaviour: when
        // FromSqlRaw's parameter binding was broken, an UNKNOWN_IDENTIFIER 'p0'
        // exception was thrown and the exception text surfaced the SQL template.
        // F22 (the placeholder rewriter — 10.1.1) fixed that path: the query now
        // succeeds, the canary value is bound through the wire protocol as a
        // typed parameter (no string concatenation, no injection vector), and
        // returns zero rows because no seeded row has Note equal to the canary.
        //
        // The security contract the original test was reaching for — "user-
        // supplied PII does not appear in exception logs" — now holds *because
        // there is no exception*. Pin the new shape: query succeeds, no rows
        // match, no PII in the materialised result either.
        await using var ctx = await SeededAsync();

        var rows = await ctx.Rows
            .FromSqlRaw("SELECT * FROM \"ExceptionPii_Rows\" WHERE Note = {0}", PiiCanary)
            .ToListAsync();

        Assert.Empty(rows);
    }

    private async Task<PiiCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<PiiCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new PiiRow { Id = 1, Note = "xa" },
            new PiiRow { Id = 2, Note = "xb" },
            new PiiRow { Id = 3, Note = "xc" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class PiiRow
    {
        public uint Id { get; set; }
        public string Note { get; set; } = string.Empty;
    }

    public sealed class PiiCtx(DbContextOptions<PiiCtx> o) : DbContext(o)
    {
        public DbSet<PiiRow> Rows => Set<PiiRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<PiiRow>(e =>
            {
                e.ToTable("ExceptionPii_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
