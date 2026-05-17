using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;
using EfClass = Microsoft.EntityFrameworkCore.EF;

namespace EF.CH.SystemTests.Translation;

/// <summary>
/// Coverage of <see cref="ClickHouseSafeCastDbFunctionsExtensions"/> — the
/// <c>to&lt;Type&gt;OrNull</c> / <c>to&lt;Type&gt;OrZero</c> / <c>parseDateTimeBestEffort*</c>
/// family. Translators for all 23 entries are wired in
/// <c>ClickHouseUtilityMethodTranslator.cs:175-199</c> but only
/// <c>ToInt32OrNull/OrZero</c> were exercised end-to-end before this file.
/// <para>
/// Each test asserts both legs of the contract: a parseable input yields the
/// numeric value, and an unparseable input yields the documented fallback
/// (NULL for <c>OrNull</c>, the zero of the target type for <c>OrZero</c>,
/// the Unix epoch for <c>parseDateTimeBestEffortOrZero</c>).
/// </para>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class SafeCastTranslationCoverageTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public SafeCastTranslationCoverageTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    private async Task<Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new Row { Id = 1, Text = "42", DateText = "2026-05-15", LooseDateText = "2026-05-15 13:45:00" },
            new Row { Id = 2, Text = "not a number", DateText = "garbage", LooseDateText = "definitely-not-a-date" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    // ---- Signed integer OrNull ----------------------------------------------

    [Fact]
    public async Task ToInt8OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt8OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt8OrNull(r.Text)).SingleAsync();
        Assert.Equal((sbyte)42, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToInt16OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt16OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt16OrNull(r.Text)).SingleAsync();
        Assert.Equal((short)42, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToInt64OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt64OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt64OrNull(r.Text)).SingleAsync();
        Assert.Equal(42L, ok);
        Assert.Null(bad);
    }

    // ---- Unsigned integer OrNull --------------------------------------------

    [Fact]
    public async Task ToUInt8OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt8OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt8OrNull(r.Text)).SingleAsync();
        Assert.Equal((byte)42, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToUInt16OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt16OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt16OrNull(r.Text)).SingleAsync();
        Assert.Equal((ushort)42, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToUInt32OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt32OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt32OrNull(r.Text)).SingleAsync();
        Assert.Equal(42u, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToUInt64OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt64OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt64OrNull(r.Text)).SingleAsync();
        Assert.Equal(42ul, ok);
        Assert.Null(bad);
    }

    // ---- Signed integer OrZero ----------------------------------------------

    [Fact]
    public async Task ToInt8OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt8OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt8OrZero(r.Text)).SingleAsync();
        Assert.Equal((sbyte)42, ok);
        Assert.Equal((sbyte)0, bad);
    }

    [Fact]
    public async Task ToInt16OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt16OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt16OrZero(r.Text)).SingleAsync();
        Assert.Equal((short)42, ok);
        Assert.Equal((short)0, bad);
    }

    [Fact]
    public async Task ToInt64OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToInt64OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToInt64OrZero(r.Text)).SingleAsync();
        Assert.Equal(42L, ok);
        Assert.Equal(0L, bad);
    }

    // ---- Unsigned integer OrZero --------------------------------------------

    [Fact]
    public async Task ToUInt8OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt8OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt8OrZero(r.Text)).SingleAsync();
        Assert.Equal((byte)42, ok);
        Assert.Equal((byte)0, bad);
    }

    [Fact]
    public async Task ToUInt16OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt16OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt16OrZero(r.Text)).SingleAsync();
        Assert.Equal((ushort)42, ok);
        Assert.Equal((ushort)0, bad);
    }

    [Fact]
    public async Task ToUInt32OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt32OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt32OrZero(r.Text)).SingleAsync();
        Assert.Equal(42u, ok);
        Assert.Equal(0u, bad);
    }

    [Fact]
    public async Task ToUInt64OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToUInt64OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToUInt64OrZero(r.Text)).SingleAsync();
        Assert.Equal(42ul, ok);
        Assert.Equal(0ul, bad);
    }

    // ---- Floating point ------------------------------------------------------

    [Fact]
    public async Task ToFloat32OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToFloat32OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToFloat32OrNull(r.Text)).SingleAsync();
        Assert.Equal(42f, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToFloat64OrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToFloat64OrNull(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToFloat64OrNull(r.Text)).SingleAsync();
        Assert.Equal(42d, ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ToFloat32OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToFloat32OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToFloat32OrZero(r.Text)).SingleAsync();
        Assert.Equal(42f, ok);
        Assert.Equal(0f, bad);
    }

    [Fact]
    public async Task ToFloat64OrZero_RoundTrips_AndReturnsZeroOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToFloat64OrZero(r.Text)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToFloat64OrZero(r.Text)).SingleAsync();
        Assert.Equal(42d, ok);
        Assert.Equal(0d, bad);
    }

    // ---- Date / DateTime parsing --------------------------------------------

    [Fact]
    public async Task ToDateOrNull_RoundTrips_AndReturnsNullOnFailure()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ToDateOrNull(r.DateText)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ToDateOrNull(r.DateText)).SingleAsync();
        Assert.Equal(new DateOnly(2026, 5, 15), ok);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ParseDateTimeBestEffortOrNull_AcceptsParseableInput_NullsGarbage()
    {
        await using var ctx = await SeededAsync();
        var ok  = await ctx.Rows.Where(r => r.Id == 1).Select(r => EfClass.Functions.ParseDateTimeBestEffortOrNull(r.LooseDateText)).SingleAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ParseDateTimeBestEffortOrNull(r.LooseDateText)).SingleAsync();
        Assert.NotNull(ok);
        // ClickHouse parseDateTimeBestEffort interprets the literal in the server's
        // session timezone. We compare on UTC components only — the date and
        // time-of-day must match, regardless of the kind/offset assigned by the driver.
        Assert.Equal(new DateTime(2026, 5, 15, 13, 45, 0), ok!.Value);
        Assert.Null(bad);
    }

    [Fact]
    public async Task ParseDateTimeBestEffortOrZero_FallsBackToUnixEpoch()
    {
        await using var ctx = await SeededAsync();
        var bad = await ctx.Rows.Where(r => r.Id == 2).Select(r => EfClass.Functions.ParseDateTimeBestEffortOrZero(r.LooseDateText)).SingleAsync();
        Assert.Equal(new DateTime(1970, 1, 1, 0, 0, 0), bad);
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public string Text { get; set; } = "";
        public string DateText { get; set; } = "";
        public string LooseDateText { get; set; } = "";
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("SafeCastCoverage_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
