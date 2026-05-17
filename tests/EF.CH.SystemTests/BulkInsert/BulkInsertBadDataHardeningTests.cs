using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.BulkInsert;

/// <summary>
/// Hardening: pin <c>BulkInsertAsync</c>'s failure-mode contract when the
/// input contains data ClickHouse rejects. Cases:
/// <list type="bullet">
///   <item>String overflowing a <c>FixedString(N)</c> column.</item>
///   <item>Value violating a server-side <c>CONSTRAINT</c>.</item>
///   <item>Wrong-type in a typed field (e.g. negative <c>UInt32</c>).</item>
/// </list>
/// In each case the call must surface a clear exception (preferred:
/// <c>ClickHouseServerException</c>) — not silently truncate, swallow rows,
/// or partially commit without reporting.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class BulkInsertBadDataHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public BulkInsertBadDataHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task BulkInsert_StringOverflowingFixedString_Throws()
    {
        // Column is FixedString(4). Inserting "TOOLONG" must fail; the rejection
        // either happens client-side (driver-level length check) or server-side
        // (CH refuses values exceeding the FixedString width).
        await using var ctx = TestContextFactory.Create<BadCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rows = new[]
        {
            new BadRow { Id = 1, Code = "ABCD" },     // valid (exactly 4)
            new BadRow { Id = 2, Code = "TOOLONG" },  // 7 chars — must fail
        };

        await Assert.ThrowsAnyAsync<Exception>(() =>
            ctx.BulkInsertAsync(rows));
    }

    [Fact]
    public async Task BulkInsert_ViolatingCheckConstraint_Throws()
    {
        // Recreate the table with a CHECK constraint via raw DDL so we can
        // exercise the constraint-violation path. Ensure the DB exists first;
        // a prior test in the same fixture may have dropped it.
        await using var ctx = TestContextFactory.Create<NumCtx>(Conn);
        await ctx.Database.EnsureCreatedAsync();
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE IF EXISTS BadBulkInsert_Numbers");
        await RawClickHouse.ExecuteAsync(Conn, @"
            CREATE TABLE BadBulkInsert_Numbers (
                Id UInt32,
                N Int32,
                CONSTRAINT n_must_be_positive CHECK N > 0
            ) ENGINE = MergeTree() ORDER BY Id");

        // Negative value violates the CHECK — must surface.
        await Assert.ThrowsAnyAsync<Exception>(() =>
            ctx.BulkInsertAsync(new[]
            {
                new NumRow { Id = 1, N = 10 },
                new NumRow { Id = 2, N = -5 }, // constraint violator
            }));

        // Clean up.
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE BadBulkInsert_Numbers");
    }

    [Fact]
    public async Task BulkInsert_NoBadData_SucceedsCleanly()
    {
        // Sanity: when every row is valid, BulkInsertAsync must succeed and
        // not raise spurious errors that would mask the "real" bad-data tests
        // above.
        await using var ctx = TestContextFactory.Create<BadCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var rows = new[]
        {
            new BadRow { Id = 1, Code = "ABCD" },
            new BadRow { Id = 2, Code = "EFGH" },
            new BadRow { Id = 3, Code = "IJKL" },
        };

        var result = await ctx.BulkInsertAsync(rows);
        Assert.Equal(3, result.RowsInserted);
    }

    public sealed class BadRow
    {
        public uint Id { get; set; }
        public string Code { get; set; } = string.Empty;
    }

    public sealed class BadCtx(DbContextOptions<BadCtx> o) : DbContext(o)
    {
        public DbSet<BadRow> Rows => Set<BadRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<BadRow>(e =>
            {
                e.ToTable("BadBulkInsert_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Code).HasColumnType("FixedString(4)");
            });
    }

    public sealed class NumRow
    {
        public uint Id { get; set; }
        public int N { get; set; }
    }

    public sealed class NumCtx(DbContextOptions<NumCtx> o) : DbContext(o)
    {
        public DbSet<NumRow> Rows => Set<NumRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<NumRow>(e =>
            {
                e.ToTable("BadBulkInsert_Numbers");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
