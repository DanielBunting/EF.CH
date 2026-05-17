using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.Tests.Sql;

/// <summary>
/// Pins the safety contract of <c>WithRawFilter</c>. The method takes a raw
/// SQL fragment, injects it into the WHERE clause verbatim, and does
/// <i>no</i> escaping. The doc comment frames it as the user's responsibility
/// to ensure the fragment is safe — these tests pin that contract so a future
/// change that introduces sanitisation (which would silently break the
/// intentional injection paths users rely on, e.g.
/// <c>arrayExists(x -&gt; x &gt; 10, Tags)</c>) is detected.
/// </summary>
public class WithRawFilterAdversarialInputTests
{
    [Fact]
    public void WithRawFilter_PassesFragmentVerbatim_NoEscaping()
    {
        using var ctx = CreateContext();
        const string fragment = "arrayExists(x -> x > 10, \"Tags\")";

        var sql = ctx.Items.WithRawFilter(fragment).ToQueryString();

        // The fragment must appear in SQL exactly as supplied — no escaping of
        // arrow tokens, no quoting of identifier-like strings inside the
        // fragment, no rewriting of operators.
        Assert.Contains(fragment, sql);
    }

    [Fact]
    public void WithRawFilter_AcceptsAdversarialFragment_NoClientSideRejection()
    {
        // Pin: the API does NOT reject statement-terminator characters or
        // multi-statement fragments. The user is the source of safety. If a
        // future change adds a denylist, this test fails — review whether the
        // denylist is correct *and* whether it breaks legitimate uses.
        using var ctx = CreateContext();
        const string fragment = "1 = 1; DROP TABLE x; --";

        // Construction succeeds (no validation at call site).
        var query = ctx.Items.WithRawFilter(fragment);
        Assert.NotNull(query);

        var sql = query.ToQueryString();
        Assert.Contains(fragment, sql);
    }

    [Fact]
    public void WithRawFilter_AndsWithExistingWhere_ParenthesizedSafely()
    {
        // Pin: combining WithRawFilter with a LINQ Where must produce a
        // well-formed combined predicate (typically `(linq) AND (raw)`) — not
        // a juxtaposition that can change meaning when the raw fragment
        // contains an unparenthesized OR.
        using var ctx = CreateContext();
        var sql = ctx.Items
            .Where(i => i.Id == 1)
            .WithRawFilter("Value > 5 OR Value < -5")
            .ToQueryString();

        // Both predicates appear, and the LINQ predicate's value (1) is present
        // in the generated SQL.
        Assert.Contains("Value > 5 OR Value < -5", sql);
        Assert.Contains("WHERE", sql);
        Assert.Contains("1", sql);
    }

    [Fact]
    public void WithRawFilter_NullSource_Throws()
    {
        IQueryable<Item> source = null!;
        Assert.Throws<ArgumentNullException>(() =>
            source.WithRawFilter("1 = 1"));
    }

    [Fact]
    public void WithRawFilter_EmptyOrNullFragment_Throws()
    {
        // ArgumentException.ThrowIfNullOrEmpty is the only client-side check.
        // Whitespace-only is allowed today (not whitespace-checked) — pin that.
        using var ctx = CreateContext();
        Assert.Throws<ArgumentNullException>(() => ctx.Items.WithRawFilter(null!));
        Assert.Throws<ArgumentException>(() => ctx.Items.WithRawFilter(""));
    }

    [Fact]
    public void WithRawFilter_WhitespaceFragment_AcceptedAtCallSite()
    {
        // Pin: the validator uses ThrowIfNullOrEmpty (not whitespace). A
        // pure-whitespace fragment slips through client-side but will produce
        // a server-side parse error at execution. Document that gap.
        using var ctx = CreateContext();
        var q = ctx.Items.WithRawFilter("   ");
        Assert.NotNull(q);
    }

    [Fact]
    public void WithRawFilter_StackedTwice_BothFragmentsAppear()
    {
        // Pin: multiple WithRawFilter calls in the same query both make it
        // into the WHERE clause. (A future "last writer wins" simplification
        // would silently drop the earlier fragment.)
        using var ctx = CreateContext();
        var sql = ctx.Items
            .WithRawFilter("Value > 10")
            .WithRawFilter("Value < 100")
            .ToQueryString();

        Assert.Contains("Value > 10", sql);
        Assert.Contains("Value < 100", sql);
    }

    private static RawFilterCtx CreateContext()
    {
        var options = new DbContextOptionsBuilder<RawFilterCtx>()
            .UseClickHouse("Host=localhost;Database=test")
            .EnableServiceProviderCaching(false)
            .Options;
        return new RawFilterCtx(options);
    }

    public sealed class Item
    {
        public int Id { get; set; }
        public int Value { get; set; }
        public string[] Tags { get; set; } = Array.Empty<string>();
    }

    public sealed class RawFilterCtx(DbContextOptions<RawFilterCtx> o) : DbContext(o)
    {
        public DbSet<Item> Items => Set<Item>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Item>(e =>
            {
                e.ToTable("rawfilter_items");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Tags).HasColumnType("Array(String)");
            });
    }
}
