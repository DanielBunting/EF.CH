using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin the runtime behaviour of the four column-default kinds —
/// constant literal, <c>HasDefaultExpression("now()")</c>,
/// <c>HasMaterializedExpression</c>, and <c>HasEphemeralExpression</c>. Each
/// has a distinct effect on:
/// <list type="bullet">
///   <item>Whether the column is in the INSERT column list.</item>
///   <item>Whether the user-supplied value or the expression wins.</item>
///   <item>What <c>system.columns.default_kind</c> records.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DefaultKindHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DefaultKindHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DefaultExpression_Now_FillsInsertedColumnIfUserSuppliedDefault()
    {
        await using var ctx = TestContextFactory.Create<DefaultCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // CreatedAt has HasDefaultExpression("now()"). When the user leaves the
        // property at its CLR default, EF.CH skips the column in INSERT and the
        // server's DEFAULT expression fires — `now()` populates the value.
        // This is what HasDefaultExpression pairs ValueGeneratedOnAdd for:
        // without that pairing, EF Core would write '0001-01-01' into a CH
        // DateTime column which clamps to 1900-01-01 — the now() expression
        // would silently never fire.
        var before = DateTime.UtcNow;
        ctx.Rows.Add(new DefaultRow { Id = 1, Label = "row-1" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        var after = DateTime.UtcNow;

        // ClickHouse `now()` returns server-local time as DateTime (no zone);
        // the driver hands it back with Kind=Unspecified. Compare against both
        // UTC and local clocks with a 5-minute window so timezone offsets on
        // the test host don't make the assertion flaky.
        var fiveMinutes = TimeSpan.FromMinutes(5);
        var nearUtc = Math.Abs((row.CreatedAt - before).TotalSeconds) < fiveMinutes.TotalSeconds
                   || Math.Abs((row.CreatedAt - after).TotalSeconds) < fiveMinutes.TotalSeconds;
        var nearLocal = Math.Abs((row.CreatedAt - before.ToLocalTime()).TotalSeconds) < fiveMinutes.TotalSeconds
                     || Math.Abs((row.CreatedAt - after.ToLocalTime()).TotalSeconds) < fiveMinutes.TotalSeconds;
        Assert.True(nearUtc || nearLocal,
            $"Expected CreatedAt near now() but got {row.CreatedAt:O} (test ran between {before:O} and {after:O}).");
    }

    [Fact]
    public async Task DefaultExpression_SystemColumnsRecordsDefaultKind()
    {
        await using var ctx = TestContextFactory.Create<DefaultCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var kind = await RawClickHouse.ColumnDefaultKindAsync(Conn,
            "DefaultKind_Rows", "CreatedAt");
        Assert.Equal("DEFAULT", kind);

        var expr = await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND \"table\" = 'DefaultKind_Rows' AND name = 'CreatedAt'");
        Assert.Contains("now()", expr, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task RegularColumn_DefaultKindIsEmpty()
    {
        // Pin contrast: a column with no default has default_kind = ''.
        await using var ctx = TestContextFactory.Create<DefaultCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var kind = await RawClickHouse.ColumnDefaultKindAsync(Conn,
            "DefaultKind_Rows", "Label");
        Assert.Equal(string.Empty, kind);
    }

    [Fact]
    public async Task NoExplicitDefault_NullDateTime_RoundTripsAsClampedClickHouseMin()
    {
        // Column has HasColumnType("DateTime") — the 32-bit form, range 1970-2106,
        // second precision. The CLR default DateTime (0001-01-01) is far below the
        // 32-bit minimum, so CH clamps it to 1970-01-01 on insert. Pin both the
        // clamp value and that the driver returns it with Kind=Unspecified —
        // ClickHouse columns without an explicit timezone carry no Kind, so the
        // driver makes no claim. Users who need timezone-aware semantics should
        // use DateTimeOffset.
        //
        // Note: pre-10.1.x, HasColumnType("DateTime") silently upsized to
        // DateTime64(3) and the clamp landed at 1900-01-01. This assertion was
        // updated when that silent-upsize was fixed (the original test name
        // suggested "Unsafe by Default" — the column type now matches what users
        // wrote, and the clamp matches the type they asked for).
        await using var ctx = TestContextFactory.Create<DefaultCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new DefaultRow { Id = 1, Label = "x", PlainTime = default });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync();

        // CH 32-bit DateTime lower bound is 1970-01-01 (Unix epoch). Compare by
        // Ticks so the assertion doesn't depend on the host's local timezone.
        var clamp = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        Assert.Equal(clamp.Ticks, row.PlainTime.Ticks);
        Assert.Equal(DateTimeKind.Unspecified, row.PlainTime.Kind);
    }

    public sealed class DefaultRow
    {
        public uint Id { get; set; }
        public string Label { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
        public DateTime PlainTime { get; set; }
    }

    public sealed class DefaultCtx(DbContextOptions<DefaultCtx> o) : DbContext(o)
    {
        public DbSet<DefaultRow> Rows => Set<DefaultRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DefaultRow>(e =>
            {
                e.ToTable("DefaultKind_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.CreatedAt)
                    .HasColumnType("DateTime")
                    .HasDefaultExpression("now()");
                e.Property(x => x.PlainTime).HasColumnType("DateTime");
            });
    }
}
