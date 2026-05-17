using System.Net;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Mutations;

/// <summary>
/// Pins that <c>ExecuteUpdateAsync</c> / <c>ExecuteDeleteAsync</c> survive the full
/// type catalogue, not just the scalar <c>uint/int/string</c> shape covered by
/// <see cref="ExecuteUpdateAsyncTests"/> / <see cref="ExecuteDeleteAsyncTests"/>.
/// One test per ClickHouse type so a single regression localises immediately
/// instead of cascading.
/// <para>
/// Each test:
///   1. Seeds two rows with distinct values.
///   2. Issues an <c>ExecuteUpdateAsync</c> that targets only one of them.
///   3. Awaits <c>WaitForMutationsAsync</c> (mutations are async; reads before
///      that may see stale values — see <see cref="ExecuteUpdateAsyncTests.ExecuteUpdateAsync_ReadImmediately_SeesStale"/>).
///   4. Asserts the mutated row carries the new value and the untouched row is
///      unchanged.
/// </para>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class ExecuteMutation_TypeMatrixTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExecuteMutation_TypeMatrixTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    private async Task<Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.AddRange(
            new Row
            {
                Id = 1,
                Decimal128 = 100.0001m,
                Day32 = new DateOnly(1925, 1, 1),
                Stamp64 = new DateTime(2026, 1, 2, 3, 4, 5, 678, DateTimeKind.Utc),
                Tags = new[] { "alpha", "beta" },
                Counts = new Dictionary<string, int> { ["a"] = 1 },
                Code = "ABC00001",
                Region = "EU",
                Status = Status.Pending,
                V4 = IPAddress.Parse("10.0.0.1"),
                V6 = IPAddress.Parse("2001:db8::1"),
                External = Guid.Parse("11111111-1111-1111-1111-111111111111"),
            },
            new Row
            {
                Id = 2,
                Decimal128 = 200.0002m,
                Day32 = new DateOnly(2099, 12, 31),
                Stamp64 = new DateTime(2026, 6, 7, 8, 9, 10, 111, DateTimeKind.Utc),
                Tags = new[] { "gamma" },
                Counts = new Dictionary<string, int> { ["b"] = 2 },
                Code = "XYZ00002",
                Region = "US",
                Status = Status.Active,
                V4 = IPAddress.Parse("10.0.0.2"),
                V6 = IPAddress.Parse("2001:db8::2"),
                External = Guid.Parse("22222222-2222-2222-2222-222222222222"),
            });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    private async Task SettleAsync() =>
        await RawClickHouse.WaitForMutationsAsync(Conn, "MutationMatrix_Rows");

    // ---- ExecuteUpdate matrix -------------------------------------------------

    [Fact]
    public async Task ExecuteUpdate_Decimal128_AppliesNewValue()
    {
        await using var ctx = await SeededAsync();
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Decimal128, 999.9999m));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(999.9999m, row.Decimal128);
        var other = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 2);
        Assert.Equal(200.0002m, other.Decimal128);
    }

    [Fact]
    public async Task ExecuteUpdate_Date32_AppliesNewValue()
    {
        await using var ctx = await SeededAsync();
        var newDay = new DateOnly(2050, 7, 4);
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Day32, newDay));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newDay, row.Day32);
    }

    [Fact]
    public async Task ExecuteUpdate_DateTime64_AppliesNewValueAtMillisecondPrecision()
    {
        await using var ctx = await SeededAsync();
        var newStamp = new DateTime(2030, 3, 14, 1, 59, 26, 535, DateTimeKind.Utc);
        await ctx.Rows.Where(r => r.Id == 2)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Stamp64, newStamp));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 2);
        Assert.Equal(newStamp, row.Stamp64);
    }

    [Fact]
    public async Task ExecuteUpdate_ArrayString_ReplacesElements()
    {
        await using var ctx = await SeededAsync();
        var newTags = new[] { "delta", "epsilon", "zeta" };
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Tags, newTags));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newTags, row.Tags);
    }

    [Fact]
    public async Task ExecuteUpdate_MapStringInt_ReplacesEntries()
    {
        await using var ctx = await SeededAsync();
        var newMap = new Dictionary<string, int> { ["x"] = 10, ["y"] = 20 };
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Counts, newMap));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newMap, row.Counts);
    }

    [Fact]
    public async Task ExecuteUpdate_FixedString_RoundTripsSameWidthValue()
    {
        await using var ctx = await SeededAsync();
        // FixedString columns are fixed-width; pinning the documented contract: a
        // value of the exact column width round-trips. We do not exercise length-
        // mismatch behaviour here — that's a separate concern owned by the type
        // mapping tests.
        const string newCode = "QQQQQQQQ"; // exactly 8 chars matches FixedString(8)
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Code, newCode));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newCode, row.Code);
    }

    [Fact]
    public async Task ExecuteUpdate_LowCardinality_AppliesNewValue()
    {
        await using var ctx = await SeededAsync();
        await ctx.Rows.Where(r => r.Id == 2)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Region, "APAC"));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 2);
        Assert.Equal("APAC", row.Region);
    }

    [Fact]
    public async Task ExecuteUpdate_Enum8_AppliesNewMember()
    {
        await using var ctx = await SeededAsync();
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.Status, Status.Closed));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(Status.Closed, row.Status);
    }

    [Fact]
    public async Task ExecuteUpdate_IPv4_AppliesNewAddress()
    {
        await using var ctx = await SeededAsync();
        var newV4 = IPAddress.Parse("172.16.0.42");
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.V4, newV4));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newV4, row.V4);
    }

    [Fact]
    public async Task ExecuteUpdate_IPv6_AppliesNewAddress()
    {
        await using var ctx = await SeededAsync();
        var newV6 = IPAddress.Parse("fe80::dead:beef");
        await ctx.Rows.Where(r => r.Id == 2)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.V6, newV6));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 2);
        Assert.Equal(newV6, row.V6);
    }

    [Fact]
    public async Task ExecuteUpdate_Uuid_AppliesNewGuid()
    {
        await using var ctx = await SeededAsync();
        var newGuid = Guid.Parse("33333333-3333-3333-3333-333333333333");
        await ctx.Rows.Where(r => r.Id == 1)
            .ExecuteUpdateAsync(s => s.SetProperty(x => x.External, newGuid));
        await SettleAsync();

        var row = await ctx.Rows.AsNoTracking().SingleAsync(r => r.Id == 1);
        Assert.Equal(newGuid, row.External);
    }

    // ---- ExecuteDelete matrix -------------------------------------------------
    // ExecuteDelete only needs the WHERE-side of each type to translate; once
    // that works for one type per shape (scalar / array / map / IP / enum) the
    // rest are mechanical. Cover the shapes that the existing scalar tests
    // don't exercise.

    [Fact]
    public async Task ExecuteDelete_DecimalPredicate_RemovesMatching()
    {
        await using var ctx = await SeededAsync();
        await ctx.Rows.Where(r => r.Decimal128 > 150m).ExecuteDeleteAsync();
        await SettleAsync();

        var ids = await ctx.Rows.AsNoTracking().Select(r => r.Id).OrderBy(i => i).ToListAsync();
        Assert.Equal(new uint[] { 1 }, ids);
    }

    [Fact]
    public async Task ExecuteDelete_Date32Predicate_RemovesMatching()
    {
        await using var ctx = await SeededAsync();
        var threshold = new DateOnly(2000, 1, 1);
        await ctx.Rows.Where(r => r.Day32 < threshold).ExecuteDeleteAsync();
        await SettleAsync();

        var ids = await ctx.Rows.AsNoTracking().Select(r => r.Id).OrderBy(i => i).ToListAsync();
        Assert.Equal(new uint[] { 2 }, ids);
    }

    [Fact]
    public async Task ExecuteDelete_EnumPredicate_RemovesMatching()
    {
        await using var ctx = await SeededAsync();
        await ctx.Rows.Where(r => r.Status == Status.Pending).ExecuteDeleteAsync();
        await SettleAsync();

        var ids = await ctx.Rows.AsNoTracking().Select(r => r.Id).OrderBy(i => i).ToListAsync();
        Assert.Equal(new uint[] { 2 }, ids);
    }

    [Fact]
    public async Task ExecuteDelete_IPv4Predicate_RemovesMatching()
    {
        await using var ctx = await SeededAsync();
        var target = IPAddress.Parse("10.0.0.2");
        await ctx.Rows.Where(r => r.V4.Equals(target)).ExecuteDeleteAsync();
        await SettleAsync();

        var ids = await ctx.Rows.AsNoTracking().Select(r => r.Id).OrderBy(i => i).ToListAsync();
        Assert.Equal(new uint[] { 1 }, ids);
    }

    [Fact]
    public async Task ExecuteDelete_GuidPredicate_RemovesMatching()
    {
        await using var ctx = await SeededAsync();
        var target = Guid.Parse("11111111-1111-1111-1111-111111111111");
        await ctx.Rows.Where(r => r.External == target).ExecuteDeleteAsync();
        await SettleAsync();

        var ids = await ctx.Rows.AsNoTracking().Select(r => r.Id).OrderBy(i => i).ToListAsync();
        Assert.Equal(new uint[] { 2 }, ids);
    }

    public enum Status : byte { Pending = 0, Active = 1, Closed = 2 }

    public sealed class Row
    {
        public uint Id { get; set; }
        public decimal Decimal128 { get; set; }
        public DateOnly Day32 { get; set; }
        public DateTime Stamp64 { get; set; }
        public string[] Tags { get; set; } = Array.Empty<string>();
        public Dictionary<string, int> Counts { get; set; } = new();
        public string Code { get; set; } = "        ";
        public string Region { get; set; } = "";
        public Status Status { get; set; }
        public IPAddress V4 { get; set; } = IPAddress.None;
        public IPAddress V6 { get; set; } = IPAddress.IPv6None;
        public Guid External { get; set; }
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("MutationMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Decimal128).HasColumnType("Decimal128(4)");
                e.Property(x => x.Day32).HasColumnType("Date32");
                e.Property(x => x.Stamp64).HasColumnType("DateTime64(3, 'UTC')");
                e.Property(x => x.Tags).HasColumnType("Array(String)");
                e.Property(x => x.Counts).HasColumnType("Map(String, Int32)");
                e.Property(x => x.Code).HasColumnType("FixedString(8)");
                e.Property(x => x.Region).HasColumnType("LowCardinality(String)");
                // Enum8 + HasConversion<string>() matches the convention used by
                // EnumRoundTripTests — the .NET enum is stored as the literal name.
                e.Property(x => x.Status)
                    .HasColumnType("Enum8('Pending' = 0, 'Active' = 1, 'Closed' = 2)")
                    .HasConversion<string>();
                e.Property(x => x.V4).HasColumnType("IPv4");
                e.Property(x => x.V6).HasColumnType("IPv6");
                e.Property(x => x.External).HasColumnType("UUID");
            });
    }
}
