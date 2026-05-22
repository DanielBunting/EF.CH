using EF.CH.Extensions;
using EF.CH.Metadata;
using EF.CH.Metadata.Internal;
using EF.CH.Tests.Sql;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Internal;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.Tests.Engines;

/// <summary>
/// DDL-emission coverage for GraphiteMergeTree. Pinned at two layers:
///   1. <see cref="IMigrationsSqlGenerator"/> directly from a hand-rolled
///      <see cref="CreateTableOperation"/> + annotations — proves the engine
///      switch case in <c>ClickHouseMigrationsSqlGenerator.GenerateEngineClause</c>.
///   2. The real <see cref="IMigrationsModelDiffer"/> + SQL gen pipeline driven by
///      <c>UseGraphiteMergeTree(...).WithRollupConfig(...)</c> — proves the fluent
///      builder writes annotations the diff/gen path picks up. Same pattern as
///      <see cref="MergeTreeDdlTests.ModelBuilder_UseReplacingMergeTree_Fluent_WithVersion_GeneratesExpectedDdl"/>.
/// Non-replicated and replicated forms are covered separately so the
/// (zkPath, replica, configSection) arg ordering is pinned against regressions in
/// <c>AppendMergeTreeFamilyEngine</c>.
/// </summary>
public class GraphiteMergeTreeDdlTests
{
    [Fact]
    public void CreateTable_WithGraphiteMergeTree_GeneratesCorrectDdl()
    {
        using var context = CreateContext();
        var generator = GetMigrationsSqlGenerator(context);

        var operation = new CreateTableOperation
        {
            Name = "metrics",
            Columns =
            {
                new AddColumnOperation { Name = "Path", ClrType = typeof(string), ColumnType = "String" },
                new AddColumnOperation { Name = "Time", ClrType = typeof(DateTime), ColumnType = "DateTime" },
                new AddColumnOperation { Name = "Value", ClrType = typeof(double), ColumnType = "Float64" },
                new AddColumnOperation { Name = "Timestamp", ClrType = typeof(uint), ColumnType = "UInt32" }
            }
        };

        operation.AddAnnotation(ClickHouseAnnotationNames.Engine, ClickHouseEngineNames.GraphiteMergeTree);
        operation.AddAnnotation(ClickHouseAnnotationNames.OrderBy, new[] { "Path", "Time" });
        operation.AddAnnotation(ClickHouseAnnotationNames.GraphiteConfigSection, "graphite_rollup");

        var sql = GenerateSql(generator, operation);

        Assert.Contains("ENGINE = GraphiteMergeTree('graphite_rollup')", sql);
        Assert.Contains("ORDER BY (\"Path\", \"Time\")", sql);
    }

    [Fact]
    public void ModelBuilder_UseGraphiteMergeTree_WithReplication_PlacesConfigSectionAfterZkArgs()
    {
        // Routed through the real differ so .WithReplication(...) lands its path
        // and replica name on the entity type (the SQL generator only reads ZK
        // path / replica name from entity annotations, never from the operation —
        // see GetReplicationPath / GetReplicaName).
        var sql = GenerateDdlFromModelViaRealDiffer<TestGraphiteEntity>(entity =>
        {
            entity.ToTable("metrics");
            entity.HasNoKey();
            entity.UseGraphiteMergeTree(x => new { x.Path, x.Time })
                  .WithRollupConfig("graphite_rollup")
                  .WithReplication("/clickhouse/tables/{uuid}/graphite", "{replica}");
        });

        // Pin the exact arg order: (zkPath, replicaName, configSection). Mirror of
        // ReplicatedReplacingMergeTree('zk', '{replica}', "Version") — replication
        // args come first, engine-specific arg last.
        Assert.Contains(
            "ENGINE = ReplicatedGraphiteMergeTree('/clickhouse/tables/{uuid}/graphite', '{replica}', 'graphite_rollup')",
            sql);
    }

    [Fact]
    public void ModelBuilder_UseGraphiteMergeTree_SetsEngineOrderByAndRollupConfig()
    {
        var builder = new ModelBuilder();

        builder.Entity<TestGraphiteEntity>(entity =>
        {
            entity.ToTable("metrics");
            entity.HasNoKey();
            entity.UseGraphiteMergeTree(x => new { x.Path, x.Time })
                  .WithRollupConfig("graphite_rollup");
        });

        var model = builder.FinalizeModel();
        var entityType = model.FindEntityType(typeof(TestGraphiteEntity))!;

        Assert.Equal(
            ClickHouseEngineNames.GraphiteMergeTree,
            entityType.FindAnnotation(ClickHouseAnnotationNames.Engine)?.Value);
        Assert.Equal(
            new[] { "Path", "Time" },
            entityType.FindAnnotation(ClickHouseAnnotationNames.OrderBy)?.Value);
        Assert.Equal(
            "graphite_rollup",
            entityType.FindAnnotation(ClickHouseAnnotationNames.GraphiteConfigSection)?.Value);
    }

    [Fact]
    public void ModelBuilder_UseGraphiteMergeTree_WithRollupConfig_GeneratesExpectedDdlViaRealDiffer()
    {
        var sql = GenerateDdlFromModelViaRealDiffer<TestGraphiteEntity>(entity =>
        {
            entity.ToTable("metrics");
            entity.HasNoKey();
            entity.UseGraphiteMergeTree(x => new { x.Path, x.Time })
                  .WithRollupConfig("graphite_rollup");
        });

        Assert.Contains("ENGINE = GraphiteMergeTree('graphite_rollup')", sql);
        Assert.Contains("ORDER BY (\"Path\", \"Time\")", sql);
    }

    [Fact]
    public void ModelBuilder_UseGraphiteMergeTree_StringOverload_SetsSameAnnotationsAsFluent()
    {
        var builder = new ModelBuilder();

        builder.Entity<TestGraphiteEntity>(entity =>
        {
            entity.ToTable("metrics");
            entity.HasNoKey();
            entity.UseGraphiteMergeTree("graphite_rollup", "Path", "Time");
        });

        var model = builder.FinalizeModel();
        var entityType = model.FindEntityType(typeof(TestGraphiteEntity))!;

        Assert.Equal(
            ClickHouseEngineNames.GraphiteMergeTree,
            entityType.FindAnnotation(ClickHouseAnnotationNames.Engine)?.Value);
        Assert.Equal(
            new[] { "Path", "Time" },
            entityType.FindAnnotation(ClickHouseAnnotationNames.OrderBy)?.Value);
        Assert.Equal(
            "graphite_rollup",
            entityType.FindAnnotation(ClickHouseAnnotationNames.GraphiteConfigSection)?.Value);
    }

    [Fact]
    public void WithRollupConfig_ThrowsOnEmptySectionName()
    {
        var builder = new ModelBuilder();

        Assert.Throws<ArgumentException>(() =>
            builder.Entity<TestGraphiteEntity>(entity =>
            {
                entity.HasNoKey();
                entity.UseGraphiteMergeTree(x => x.Path).WithRollupConfig("   ");
            }));
    }

    private static TestDbContext CreateContext()
    {
        var options = new DbContextOptionsBuilder<TestDbContext>()
            .UseClickHouse("Host=localhost;Database=test")
            .Options;
        return new TestDbContext(options);
    }

    private static IMigrationsSqlGenerator GetMigrationsSqlGenerator(DbContext context)
        => ((IInfrastructure<IServiceProvider>)context).Instance.GetService<IMigrationsSqlGenerator>()!;

    private static string GenerateSql(IMigrationsSqlGenerator generator, MigrationOperation operation)
    {
        var commands = generator.Generate(new[] { operation });
        return string.Join("\n", commands.Select(c => c.CommandText));
    }

    private static string GenerateDdlFromModelViaRealDiffer<TEntity>(
        Action<EntityTypeBuilder<TEntity>> configure)
        where TEntity : class
    {
        // EnableServiceProviderCaching(false) prevents EF Core from reusing a frozen
        // model across tests in this class — matches the pattern in MergeTreeDdlTests.
        var options = new DbContextOptionsBuilder<FluentDdlContext>()
            .UseClickHouse("Host=localhost;Database=test")
            .EnableServiceProviderCaching(false)
            .Options;
        using var context = new FluentDdlContext(options, mb => mb.Entity<TEntity>(configure));

        var sp = ((IInfrastructure<IServiceProvider>)context).Instance;
        var differ = sp.GetRequiredService<IMigrationsModelDiffer>();
        var generator = sp.GetRequiredService<IMigrationsSqlGenerator>();
        var designModel = sp.GetRequiredService<Microsoft.EntityFrameworkCore.Metadata.IDesignTimeModel>().Model;

        var operations = differ.GetDifferences(source: null, target: designModel.GetRelationalModel());
        var commands = generator.Generate(operations, designModel);
        return string.Join("\n", commands.Select(c => c.CommandText));
    }

    private sealed class FluentDdlContext : DbContext
    {
        private readonly Action<ModelBuilder> _configure;

        public FluentDdlContext(DbContextOptions<FluentDdlContext> options, Action<ModelBuilder> configure)
            : base(options) => _configure = configure;

        protected override void OnModelCreating(ModelBuilder mb) => _configure(mb);
    }
}

public class TestGraphiteEntity
{
    public string Path { get; set; } = string.Empty;
    public DateTime Time { get; set; }
    public double Value { get; set; }
    public uint Timestamp { get; set; }
}
