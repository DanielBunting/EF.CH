using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <see cref="Guid"/> → ClickHouse <c>UUID</c> round-trip
/// across known historically-buggy boundaries:
/// <list type="bullet">
///   <item>All-zero <see cref="Guid.Empty"/>.</item>
///   <item>All-bits-set Guid (every byte 0xFF).</item>
///   <item>The Guid byte order differs between .NET (little-endian for the
///         first three groups) and most other systems; a mis-byte-swap shows
///         up as a different string representation after round-trip.</item>
///   <item>WHERE filtering on Guid — must compare correctly.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class GuidUuidRoundTripHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public GuidUuidRoundTripHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task GuidEmpty_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(Guid.Empty, row.Value);
    }

    [Fact]
    public async Task AllBitsSetGuid_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        var allBits = new Guid(new byte[]
        {
            0xff, 0xff, 0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        });

        var row = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(allBits, row.Value);
    }

    [Fact]
    public async Task KnownGuid_RoundTripsByteForByte()
    {
        // Use a fixed Guid with distinct bytes in every position so any
        // byte-order bug surfaces as a mismatch.
        var known = new Guid("01234567-89ab-cdef-0123-456789abcdef");

        await using var ctx = TestContextFactory.Create<GuidCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.Add(new GuidRow { Id = 99, Value = known });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var row = await ctx.Rows.SingleAsync();
        Assert.Equal(known, row.Value);
        Assert.Equal("01234567-89ab-cdef-0123-456789abcdef", row.Value.ToString());
    }

    [Fact]
    public async Task WhereOnGuid_FiltersServerSide()
    {
        var known = new Guid("aabbccdd-eeff-0011-2233-445566778899");

        await using var ctx = TestContextFactory.Create<GuidCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new GuidRow { Id = 1, Value = known },
            new GuidRow { Id = 2, Value = Guid.NewGuid() },
            new GuidRow { Id = 3, Value = Guid.NewGuid() });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var hit = await ctx.Rows.SingleAsync(r => r.Value == known);
        Assert.Equal(1u, hit.Id);
    }

    [Fact]
    public async Task BulkInsert_OfGuids_PreservesEveryValue()
    {
        const int count = 1_000;

        await using var ctx = TestContextFactory.Create<GuidCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rows = new List<GuidRow>(count);
        for (uint i = 1; i <= count; i++)
            rows.Add(new GuidRow { Id = i, Value = Guid.NewGuid() });

        await ctx.BulkInsertAsync(rows, opts => opts.BatchSize = 250);

        var got = await ctx.Rows.OrderBy(r => r.Id).ToListAsync();
        Assert.Equal(count, got.Count);

        // Pick a random sample and confirm byte-identical match.
        var rng = new Random(101);
        for (var i = 0; i < 20; i++)
        {
            var idx = rng.Next(count);
            Assert.Equal(rows[idx].Value, got[idx].Value);
        }
    }

    private async Task<GuidCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<GuidCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        var allBits = new Guid(new byte[]
        {
            0xff, 0xff, 0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        });
        ctx.Rows.AddRange(
            new GuidRow { Id = 1, Value = Guid.Empty },
            new GuidRow { Id = 2, Value = allBits },
            new GuidRow { Id = 3, Value = new Guid("12345678-90ab-cdef-1234-567890abcdef") });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class GuidRow
    {
        public uint Id { get; set; }
        public Guid Value { get; set; }
    }

    public sealed class GuidCtx(DbContextOptions<GuidCtx> o) : DbContext(o)
    {
        public DbSet<GuidRow> Rows => Set<GuidRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<GuidRow>(e =>
            {
                e.ToTable("GuidUuid_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Value).HasColumnType("UUID");
            });
    }
}
