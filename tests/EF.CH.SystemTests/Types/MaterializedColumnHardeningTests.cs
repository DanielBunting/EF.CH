using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <c>HasMaterializedExpression</c> end-to-end. A MATERIALIZED
/// column is computed server-side from other columns and must not be supplied
/// by the user on INSERT. The fluent method exists; the runtime contract is:
/// <list type="bullet">
///   <item>DDL declares the column with the right MATERIALIZED clause.</item>
///   <item>EF.CH does NOT include the column in the generated INSERT column list.</item>
///   <item>SELECT returns the computed value, not the .NET default.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MaterializedColumnHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MaterializedColumnHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task MaterializedExpression_OnInsert_ServerComputesValue()
    {
        await using var ctx = TestContextFactory.Create<MatCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.Add(new MatRow { Id = 1, Amount = 100 });
        ctx.Rows.Add(new MatRow { Id = 2, Amount = 250 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // The Tax column is MATERIALIZED as Amount * 0.1.
        // Read back via raw SQL to confirm the server computed it.
        var tax1 = await RawClickHouse.ScalarAsync<decimal>(Conn,
            "SELECT Tax FROM \"MaterializedColumnRows\" WHERE Id = 1");
        Assert.Equal(10.0m, tax1);

        var tax2 = await RawClickHouse.ScalarAsync<decimal>(Conn,
            "SELECT Tax FROM \"MaterializedColumnRows\" WHERE Id = 2");
        Assert.Equal(25.0m, tax2);
    }

    [Fact]
    public async Task MaterializedColumn_DefaultKindIsMaterialized()
    {
        await using var ctx = TestContextFactory.Create<MatCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var kind = await RawClickHouse.ColumnDefaultKindAsync(Conn,
            "MaterializedColumnRows", "Tax");
        Assert.Equal("MATERIALIZED", kind);
    }

    [Fact]
    public async Task MaterializedColumn_NotInGeneratedInsertColumnList()
    {
        // Pin: the generated INSERT must not list the materialized column.
        // If it did, the user's default (.NET) value would override the
        // server-computed expression.
        await using var ctx = TestContextFactory.Create<MatCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // Add an entry where the CLR default for Tax (0m) would mask the
        // computed value (Amount * 0.1 = 50m) if the column slipped into
        // the INSERT list.
        ctx.Rows.Add(new MatRow { Id = 99, Amount = 500m });
        await ctx.SaveChangesAsync();

        var tax = await RawClickHouse.ScalarAsync<decimal>(Conn,
            "SELECT Tax FROM \"MaterializedColumnRows\" WHERE Id = 99");
        Assert.Equal(50.0m, tax);
    }

    public sealed class MatRow
    {
        public uint Id { get; set; }
        public decimal Amount { get; set; }
        public decimal Tax { get; set; }
    }

    public sealed class MatCtx(DbContextOptions<MatCtx> o) : DbContext(o)
    {
        public DbSet<MatRow> Rows => Set<MatRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MatRow>(e =>
            {
                e.ToTable("MaterializedColumnRows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Amount).HasColumnType("Decimal(18,2)");
                e.Property(x => x.Tax)
                    .HasColumnType("Decimal(18,2)")
                    .HasMaterializedExpression("Amount * 0.1");
            });
    }
}
