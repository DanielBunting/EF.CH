using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Xunit;

namespace EF.CH.SystemTests.Migrations;

/// <summary>
/// Hardening: pin that calling <c>Database.MigrateAsync</c> on an already-
/// migrated database is a complete no-op — no thrown exception, no duplicate
/// history rows, no schema-level side effects. The existing
/// <c>MigrateMultiStepTests</c> covers partial-apply scenarios; replay-safety
/// after a full apply is the missing slice. Production code that calls
/// <c>MigrateAsync</c> at process start will hit this path on every restart.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class MigrationReplayHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MigrationReplayHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MigrateAsync_CalledTwice_DoesNotDuplicateHistory()
    {
        await Reset();

        // First call applies the migrations.
        await using (var ctx = TestContextFactory.Create<ReplayCtx>(Conn))
        {
            await ctx.Database.MigrateAsync();
        }

        var firstHistory = await RawClickHouse.ColumnAsync<string>(Conn,
            "SELECT MigrationId FROM \"__EFMigrationsHistory\" ORDER BY MigrationId");

        // Second call: must be a no-op. No new history rows, no schema changes.
        await using (var ctx = TestContextFactory.Create<ReplayCtx>(Conn))
        {
            await ctx.Database.MigrateAsync();
        }

        var secondHistory = await RawClickHouse.ColumnAsync<string>(Conn,
            "SELECT MigrationId FROM \"__EFMigrationsHistory\" ORDER BY MigrationId");

        Assert.Equal(firstHistory, secondHistory);
    }

    [Fact]
    public async Task MigrateAsync_CalledManyTimes_RemainsIdempotent()
    {
        // Replay 5 more times beyond the first apply; total 6 calls. The
        // history table count must equal the migration count.
        await Reset();

        for (var i = 0; i < 6; i++)
        {
            await using var ctx = TestContextFactory.Create<ReplayCtx>(Conn);
            await ctx.Database.MigrateAsync();
        }

        var count = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM \"__EFMigrationsHistory\"");
        Assert.Equal(2UL, count); // 0001 + 0002
    }

    [Fact]
    public async Task MigrateAsync_AfterFullApply_LeavesSchemaStateUnchanged()
    {
        // Sanity: after replay, the migrated tables are still there with the
        // expected column shape. A regression that re-runs CREATE TABLE on
        // each call would either throw (CREATE TABLE without IF NOT EXISTS)
        // or be a no-op (IF NOT EXISTS) — pin the latter.
        await Reset();

        await using (var ctx = TestContextFactory.Create<ReplayCtx>(Conn))
        {
            await ctx.Database.MigrateAsync();
            await ctx.Database.MigrateAsync();
        }

        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "MR_widgets"));

        var noteType = await RawClickHouse.ColumnTypeAsync(Conn, "MR_widgets", "Note");
        Assert.Equal("String", noteType);
    }

    private async Task Reset()
    {
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE IF EXISTS \"MR_widgets\"");
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE IF EXISTS \"__EFMigrationsHistory\"");
    }

    private sealed class ReplayStub { public uint Id { get; set; } }

    public sealed class ReplayCtx(DbContextOptions<ReplayCtx> o) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<ReplayStub>(e =>
            {
                e.ToTable("Stub_Mr");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    [DbContext(typeof(ReplayCtx))]
    [Migration("0001_CreateWidgets")]
    public sealed class M01_CreateWidgets : Migration
    {
        protected override void Up(MigrationBuilder mb)
        {
            mb.CreateTable(
                name: "MR_widgets",
                columns: t => new
                {
                    Id = t.Column<uint>(nullable: false),
                    Name = t.Column<string>(nullable: false),
                },
                constraints: t => t.PrimaryKey("PK_MR_widgets", x => x.Id));
        }

        protected override void Down(MigrationBuilder mb) => mb.DropTable("MR_widgets");
    }

    [DbContext(typeof(ReplayCtx))]
    [Migration("0002_AddNoteColumn")]
    public sealed class M02_AddNoteColumn : Migration
    {
        protected override void Up(MigrationBuilder mb)
        {
            mb.AddColumn<string>(
                name: "Note",
                table: "MR_widgets",
                nullable: false,
                defaultValue: "");
        }

        protected override void Down(MigrationBuilder mb)
        {
            mb.DropColumn(name: "Note", table: "MR_widgets");
        }
    }
}
