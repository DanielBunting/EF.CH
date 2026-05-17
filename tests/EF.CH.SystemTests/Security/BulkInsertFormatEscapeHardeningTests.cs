using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Security;

/// <summary>
/// Security: pin round-trip fidelity for bulk-insert values that contain
/// format-relevant characters. ClickHouse formats like TSV / CSV / RowBinary
/// each have their own escape rules, and a value that isn't escaped
/// correctly can split into a fake row, corrupt the next column, or
/// (worst case) embed structured data that downstream consumers treat as
/// trusted. Existing <c>BulkInsertBadDataHardeningTests</c> covers
/// some bad-data shapes; this file pins the security-relevant subset:
/// tab, newline, carriage return, null byte, backslash, double-quote,
/// and the format-specific row separator.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class BulkInsertFormatEscapeHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public BulkInsertFormatEscapeHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task WhitespaceAndDelimiters_RoundTripExactly_NoExtraRowsInjected()
    {
        // Pin: a single row whose string column contains every format
        // delimiter must arrive as one row with the bytes intact — not
        // split into multiple rows or have its column boundary shifted.
        await using var ctx = await SeededAsync();

        var tricky = "row-start\tTAB\nLF\rCR\\BS\"DQ'SQ,COMMA;SEMI";

        ctx.Rows.Add(new EscapeRow { Id = 1, Payload = tricky });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // Exactly one row exists.
        Assert.Equal(1uL, await RawClickHouse.RowCountAsync(Conn, "BulkInsertEscape_Rows"));

        // The payload bytes survive verbatim.
        var stored = await ctx.Rows.AsNoTracking().Where(r => r.Id == 1).Select(r => r.Payload).SingleAsync();
        Assert.Equal(tricky, stored);
    }

    [Fact]
    public async Task NullByteInPayload_RoundTripsIntactWithoutTruncation()
    {
        // Pin: an embedded null byte must NOT truncate the string. C-style
        // string handling that treats `\0` as a terminator is a classic
        // smuggling vector — a long payload whose tail is hidden behind a
        // null could pass a length check while delivering attacker bytes.
        await using var ctx = await SeededAsync();

        var withNul = "visible-prefix\0attacker-suffix-must-survive";

        ctx.Rows.Add(new EscapeRow { Id = 2, Payload = withNul });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var stored = await ctx.Rows.AsNoTracking().Where(r => r.Id == 2).Select(r => r.Payload).SingleAsync();
        Assert.Equal(withNul, stored);
        Assert.Equal(withNul.Length, stored.Length);
    }

    [Fact]
    public async Task EscapedFakeRowInValue_DoesNotProduceAdditionalDbRow()
    {
        // Pin: a payload that *looks* like a complete TSV row (id\tname\n…)
        // doesn't smuggle a second row into the bulk insert. Anyone with
        // server-side log access who later parses error messages or trace
        // logs assuming row boundaries trusts that the count matches.
        await using var ctx = await SeededAsync();

        var fakeRow = "real-payload\n9999\tinjected-by-attacker\n";

        ctx.Rows.Add(new EscapeRow { Id = 3, Payload = fakeRow });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // Exactly one row exists.
        Assert.Equal(1uL, await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM \"BulkInsertEscape_Rows\""));

        // No row with the smuggled id 9999.
        var hasInjected = await ctx.Rows.AnyAsync(r => r.Id == 9999);
        Assert.False(hasInjected, "Bulk insert appears to have split a value into a second row");
    }

    [Fact]
    public async Task ManyRowsWithMixedDelimiters_AllArriveInOrder()
    {
        // Pin: a batch with several adversarial values in different columns
        // doesn't mix up row boundaries. This catches subtle bugs where a
        // mid-batch escape error realigns subsequent rows by one column.
        await using var ctx = await SeededAsync();

        var batch = new[]
        {
            new EscapeRow { Id = 10, Payload = "leading-tab\there" },
            new EscapeRow { Id = 11, Payload = "trailing-newline-here\n" },
            new EscapeRow { Id = 12, Payload = "embedded-quote\"here" },
            new EscapeRow { Id = 13, Payload = "double-backslash\\\\here" },
            new EscapeRow { Id = 14, Payload = "mixed\r\n\t\\\"value" },
        };
        ctx.Rows.AddRange(batch);
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var stored = await ctx.Rows.AsNoTracking()
            .Where(r => r.Id >= 10 && r.Id <= 14)
            .OrderBy(r => r.Id)
            .ToListAsync();

        Assert.Equal(5, stored.Count);
        for (int i = 0; i < batch.Length; i++)
        {
            Assert.Equal(batch[i].Id, stored[i].Id);
            Assert.Equal(batch[i].Payload, stored[i].Payload);
        }
    }

    private async Task<EscapeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EscapeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        return ctx;
    }

    public sealed class EscapeRow
    {
        public uint Id { get; set; }
        public string Payload { get; set; } = string.Empty;
    }

    public sealed class EscapeCtx(DbContextOptions<EscapeCtx> o) : DbContext(o)
    {
        public DbSet<EscapeRow> Rows => Set<EscapeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EscapeRow>(e =>
            {
                e.ToTable("BulkInsertEscape_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
