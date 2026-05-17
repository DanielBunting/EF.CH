using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Xunit;

namespace EF.CH.SystemTests.Migrations;

/// <summary>
/// Hardening: pin that when a user <b>hand-writes</b> a <c>Down()</c> body, the
/// migrator executes it correctly against ClickHouse. This is <i>not</i> an
/// endorsement of rollback as a production pattern — see
/// <c>docs/migrations/overview.md</c> and the
/// <see cref="EF.CH.Infrastructure.ClickHouseDownMigrationNotSupportedException"/>
/// the scaffolder injects into generated Downs by default. ClickHouse lacks
/// multi-statement transactions, so if a multi-step Down fails partway through
/// the schema is left in an indeterminate state and there is no automatic undo.
///
/// <para>
/// The pin matters because the <c>ClickHouseMigrationsSqlGenerator</c> overrides
/// for <c>DropTable</c>, <c>DropColumn</c>, <c>RenameTable</c>, <c>RenameColumn</c>,
/// and <c>DropIndex</c> all need to emit valid SQL — a regression that broke
/// any of them would silently break hand-written Downs without showing up in
/// the forward-migration test surface. The tests below give users who choose
/// to write their own Downs (knowingly accepting the partial-failure risk) a
/// guarantee that the SQL emission half of the contract holds.
/// </para>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public class HandWrittenDownMigrationsExecuteCorrectlyTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public HandWrittenDownMigrationsExecuteCorrectlyTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Migrate_ToMigration1_AfterApplying2_RollsBack()
    {
        await Reset();

        // Apply both migrations forward.
        await using (var ctx = TestContextFactory.Create<RollbackCtx>(Conn))
        {
            await ctx.Database.MigrateAsync();
        }
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "RB_orders"));

        var preDownColType = await RawClickHouse.ColumnTypeAsync(Conn, "RB_orders", "Discount");
        Assert.Contains("Decimal", preDownColType);

        // Roll back to the first migration — Down() of the second should drop the
        // Discount column. The Migration IDs use the EF Core convention of a 14-digit
        // timestamp prefix (yyyyMMddHHmmss) so `IMigrationsAssembly.FindMigrationId`
        // can resolve them; without that prefix the assembly's lookup returns null
        // even when the migration is correctly discovered by class scanning.
        await using (var ctx = TestContextFactory.Create<RollbackCtx>(Conn))
        {
            var migrator = ctx.GetService<IMigrator>();
            await migrator.MigrateAsync("20260101000001_Rb_CreateOrders");
        }

        // Discount column is gone; orders table still present.
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "RB_orders"));
        var historyIds = await RawClickHouse.ColumnAsync<string>(Conn,
            "SELECT MigrationId FROM \"__EFMigrationsHistory\" ORDER BY MigrationId");
        Assert.Equal(new[] { "20260101000001_Rb_CreateOrders" }, historyIds);

        // Confirm the column really left the schema.
        var colCount = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM system.columns WHERE database = currentDatabase() AND \"table\" = 'RB_orders' AND name = 'Discount'");
        Assert.Equal(0UL, colCount);
    }

    [Fact]
    public async Task Migrate_ToZero_AfterFullApply_DropsAllTables()
    {
        await Reset();

        await using (var ctx = TestContextFactory.Create<RollbackCtx>(Conn))
        {
            await ctx.Database.MigrateAsync();
        }
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "RB_orders"));

        // Roll back to the empty initial state.
        await using (var ctx = TestContextFactory.Create<RollbackCtx>(Conn))
        {
            var migrator = ctx.GetService<IMigrator>();
            await migrator.MigrateAsync(Microsoft.EntityFrameworkCore.Migrations.Migration.InitialDatabase);
        }

        Assert.False(await RawClickHouse.TableExistsAsync(Conn, "RB_orders"));

        // History table either gone or empty depending on provider behaviour;
        // pin that no migrations remain recorded.
        var historyRowCount = await RawClickHouse.ScalarAsync<ulong>(Conn,
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = '__EFMigrationsHistory'");
        if (historyRowCount > 0)
        {
            var remaining = await RawClickHouse.ScalarAsync<ulong>(Conn,
                "SELECT count() FROM \"__EFMigrationsHistory\"");
            Assert.Equal(0UL, remaining);
        }
    }

    private async Task Reset()
    {
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE IF EXISTS \"RB_orders\"");
        await RawClickHouse.ExecuteAsync(Conn, "DROP TABLE IF EXISTS \"__EFMigrationsHistory\"");
    }

    private sealed class RollbackStub { public uint Id { get; set; } }

    public sealed class RollbackCtx(DbContextOptions<RollbackCtx> o) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RollbackStub>(e =>
            {
                e.ToTable("Stub_Rb");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    [DbContext(typeof(RollbackCtx))]
    [Migration("20260101000001_Rb_CreateOrders")]
    public sealed class M01_CreateOrders : Migration
    {
        protected override void Up(MigrationBuilder mb)
        {
            mb.CreateTable(
                name: "RB_orders",
                columns: t => new
                {
                    Id = t.Column<uint>(nullable: false),
                    UserId = t.Column<uint>(nullable: false),
                },
                constraints: t => t.PrimaryKey("PK_RB_orders", x => x.Id));
        }

        protected override void Down(MigrationBuilder mb) => mb.DropTable("RB_orders");
    }

    [DbContext(typeof(RollbackCtx))]
    [Migration("20260101000002_Rb_AddDiscount")]
    public sealed class M02_AddDiscount : Migration
    {
        protected override void Up(MigrationBuilder mb)
        {
            mb.AddColumn<decimal>(
                name: "Discount",
                table: "RB_orders",
                nullable: false,
                defaultValue: 0m);
        }

        protected override void Down(MigrationBuilder mb)
        {
            mb.DropColumn(name: "Discount", table: "RB_orders");
        }
    }
}
