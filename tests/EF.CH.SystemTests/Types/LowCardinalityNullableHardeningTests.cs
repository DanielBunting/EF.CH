using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <c>LowCardinality(Nullable(String))</c> round-trip including
/// NULL values, deduplicated tail, and WHERE-clause comparisons. The fluent
/// <c>HasLowCardinality</c> on a nullable string property must auto-wrap the
/// column type with <c>Nullable(...)</c>; the storage and serializer paths
/// then need to handle the dictionary-encoded NULL marker correctly.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class LowCardinalityNullableHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public LowCardinalityNullableHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task NullValue_RoundTripsAsNull()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Null(row.Status);
    }

    [Fact]
    public async Task NonNullValue_RoundTripsExactly()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal("active", row.Status);
    }

    [Fact]
    public async Task DuplicateValues_AcrossRows_AllReadBackCorrectly()
    {
        await using var ctx = await SeededAsync();

        // Rows 1 and 4 both have "active". Dictionary encoding shouldn't
        // collapse them at the row level.
        var actives = await ctx.Rows
            .Where(r => r.Status == "active")
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();
        Assert.Equal(new uint[] { 1, 4 }, actives);
    }

    [Fact]
    public async Task WhereStatusIsNull_FindsTheNullRow()
    {
        // ClickHouse NULL = NULL is unknown, so `r.Status == null` translates
        // to `IS NULL` on the server. Pin that.
        await using var ctx = await SeededAsync();

        var nulls = await ctx.Rows
            .Where(r => r.Status == null)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 3 }, nulls);
    }

    [Fact]
    public async Task ColumnType_IsLowCardinalityWrappedNullableString()
    {
        await using var ctx = await SeededAsync();

        var colType = await RawClickHouse.ColumnTypeAsync(Conn,
            "LowCardinalityNullable_Rows", "Status");
        Assert.Equal("LowCardinality(Nullable(String))", colType);
    }

    private async Task<LcCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<LcCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new LcRow { Id = 1, Status = "active" },
            new LcRow { Id = 2, Status = "inactive" },
            new LcRow { Id = 3, Status = null },
            new LcRow { Id = 4, Status = "active" },
            new LcRow { Id = 5, Status = "pending" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class LcRow
    {
        public uint Id { get; set; }
        public string? Status { get; set; }
    }

    public sealed class LcCtx(DbContextOptions<LcCtx> o) : DbContext(o)
    {
        public DbSet<LcRow> Rows => Set<LcRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<LcRow>(e =>
            {
                e.ToTable("LowCardinalityNullable_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Status).HasLowCardinality();
            });
    }
}
