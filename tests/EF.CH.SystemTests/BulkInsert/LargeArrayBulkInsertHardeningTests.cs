using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.BulkInsert;

/// <summary>
/// Hardening: pin that <c>BulkInsertAsync</c> survives rows carrying very
/// large <c>Array(Int64)</c> payloads end-to-end. Bulk insert formats arrays
/// inline, so an oversized element count tests:
/// <list type="bullet">
///   <item>The driver's array-encoding path doesn't truncate or overflow.</item>
///   <item>The HTTP/Native protocol handles the payload size without timing out.</item>
///   <item>EF.CH's row-by-row serialisation doesn't allocate the whole batch
///         into one giant string (which would OOM on a real prod load).</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class LargeArrayBulkInsertHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public LargeArrayBulkInsertHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task BulkInsert_TenThousandElementArrayPerRow_RoundTripsExactly()
    {
        const int rowCount = 20;
        const int arraySize = 10_000;

        await using var ctx = TestContextFactory.Create<ArrCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rng = new Random(42);
        var rows = new List<ArrRow>(rowCount);
        for (var i = 0; i < rowCount; i++)
        {
            var values = new long[arraySize];
            for (var j = 0; j < arraySize; j++)
                values[j] = rng.NextInt64(long.MinValue / 2, long.MaxValue / 2);
            rows.Add(new ArrRow { Id = (uint)(i + 1), Values = values });
        }

        var result = await ctx.BulkInsertAsync(rows, opts =>
        {
            opts.BatchSize = 5;
        });
        Assert.Equal(rowCount, result.RowsInserted);

        // Verify a sample row round-trips byte-identical.
        var sampleId = 7u;
        var sampleRow = await ctx.Rows.SingleAsync(r => r.Id == sampleId);
        Assert.Equal(rows.Single(r => r.Id == sampleId).Values, sampleRow.Values);

        // Verify total element count via server-side aggregate (cheaper than
        // shipping rowCount×arraySize back to the client).
        var totalElements = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT toUInt64(sum(length(Values))) FROM \"LargeArrayBulkInsert_Rows\"");
        Assert.Equal((ulong)(rowCount * arraySize), totalElements);
    }

    [Fact]
    public async Task BulkInsert_HundredThousandElementSingleRow_RoundTripsExactly()
    {
        const int arraySize = 100_000;

        await using var ctx = TestContextFactory.Create<ArrCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var values = new long[arraySize];
        for (var i = 0; i < arraySize; i++) values[i] = i + 1; // dense, predictable

        await ctx.BulkInsertAsync(new[] { new ArrRow { Id = 1, Values = values } });

        // Server-side check: sum should be arithmetic series 1..N.
        var expected = (ulong)arraySize * (arraySize + 1) / 2;
        var observed = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT toUInt64(arraySum(Values)) FROM \"LargeArrayBulkInsert_Rows\" WHERE Id = 1");
        Assert.Equal(expected, observed);

        // Also verify length.
        var len = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT toUInt64(length(Values)) FROM \"LargeArrayBulkInsert_Rows\" WHERE Id = 1");
        Assert.Equal((ulong)arraySize, len);
    }

    [Fact]
    public async Task BulkInsert_MixedEmptyAndPopulatedArrays_PreservesEachShape()
    {
        await using var ctx = TestContextFactory.Create<ArrCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rows = new[]
        {
            new ArrRow { Id = 1, Values = Array.Empty<long>() },
            new ArrRow { Id = 2, Values = new long[] { -1L, 0L, 1L } },
            new ArrRow { Id = 3, Values = new long[] { long.MinValue, 0L, long.MaxValue } },
            new ArrRow { Id = 4, Values = Array.Empty<long>() },
        };
        await ctx.BulkInsertAsync(rows);

        var got = await ctx.Rows.OrderBy(r => r.Id).ToListAsync();
        Assert.Equal(4, got.Count);
        Assert.Empty(got[0].Values);
        Assert.Equal(new long[] { -1, 0, 1 }, got[1].Values);
        Assert.Equal(new long[] { long.MinValue, 0, long.MaxValue }, got[2].Values);
        Assert.Empty(got[3].Values);
    }

    public sealed class ArrRow
    {
        public uint Id { get; set; }
        public long[] Values { get; set; } = Array.Empty<long>();
    }

    public sealed class ArrCtx(DbContextOptions<ArrCtx> o) : DbContext(o)
    {
        public DbSet<ArrRow> Rows => Set<ArrRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<ArrRow>(e =>
            {
                e.ToTable("LargeArrayBulkInsert_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Values).HasColumnType("Array(Int64)");
            });
    }
}
