using EF.CH.Design.Internal;
using EF.CH.Metadata;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore.Scaffolding;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.SystemTests.Scaffolding;

/// <summary>
/// Pins the scaffolder's *current* behaviour for engines that <c>ClickHouseEngineParser</c>
/// does not extract parameters from: Distributed, KeeperMap, and external integration engines
/// (PostgreSQL/MySQL/Redis/ODBC). Each scaffold call should return the table with the engine
/// name preserved on <see cref="ClickHouseAnnotationNames.Engine"/>, but parameter-derived
/// annotations (sharding key, root path, external engine arguments) are absent — these are
/// the "silent loss" surfaces the audit calls out.
///
/// Also pins the dictionary-exclusion filter from
/// <c>ClickHouseDatabaseModelFactory.cs:128</c> from the engine-coverage angle.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ReverseEngineeringEnginesTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ReverseEngineeringEnginesTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Scaffold_Distributed_PreservesEngineName_DropsShardingKey()
    {
        await ResetAsync();

        // The local backing table must exist before the Distributed table can be created.
        await RawClickHouse.ExecuteAsync(Conn,
            "CREATE TABLE events_local (id UInt64, user_id UInt64) ENGINE = MergeTree() ORDER BY id");

        // test_shard_localhost is a built-in cluster shipped with the official ClickHouse image.
        // If a future image drops it the test will fail loudly — that's the right signal.
        await RawClickHouse.ExecuteAsync(Conn, @"
            CREATE TABLE events_dist (id UInt64, user_id UInt64)
            ENGINE = Distributed(test_shard_localhost, currentDatabase(), events_local, user_id)");

        var model = CreateFactory().Create(Conn, new DatabaseModelFactoryOptions());
        var t = model.Tables.Single(x => x.Name == "events_dist");

        Assert.Equal("Distributed", t[ClickHouseAnnotationNames.Engine]);

        // Pin gap: the engine parser does not extract Distributed parameters.
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.DistributedShardingKey));
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.DistributedCluster));
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.DistributedDatabase));
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.DistributedTable));
    }

    [Fact]
    public async Task Scaffold_KeeperMap_PreservesEngineName_DropsRootPath()
    {
        await ResetAsync();

        await RawClickHouse.ExecuteAsync(Conn, @"
            CREATE TABLE kv (id UInt64, val String)
            ENGINE = KeeperMap('/clickhouse/keeper_map/test_kv')
            PRIMARY KEY id");

        var model = CreateFactory().Create(Conn, new DatabaseModelFactoryOptions());
        var t = model.Tables.Single(x => x.Name == "kv");

        Assert.Equal("KeeperMap", t[ClickHouseAnnotationNames.Engine]);

        // Pin gap: KeeperMap root path / keys limit are not extracted.
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.KeeperMapRootPath));
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.KeeperMapKeysLimit));
    }

    [Theory]
    [InlineData("PostgreSQL",
        "CREATE TABLE ext_pg (id UInt32, name String) ENGINE = PostgreSQL('pg:5432', 'db', 'tbl', 'user', 'pass')",
        "ext_pg")]
    [InlineData("MySQL",
        "CREATE TABLE ext_my (id UInt32, name String) ENGINE = MySQL('mysql:3306', 'db', 'tbl', 'user', 'pass')",
        "ext_my")]
    public async Task Scaffold_ExternalEngine_PreservesEngineName_DropsArguments(
        string expectedEngine, string ddl, string tableName)
    {
        await ResetAsync();

        // The CREATE TABLE itself does NOT contact the external system — ClickHouse only validates
        // the engine clause syntax. So scaffolding works without Postgres/MySQL containers running.
        await RawClickHouse.ExecuteAsync(Conn, ddl);

        var model = CreateFactory().Create(Conn, new DatabaseModelFactoryOptions());
        var t = model.Tables.Single(x => x.Name == tableName);

        Assert.Equal(expectedEngine, t[ClickHouseAnnotationNames.Engine]);

        // Pin gap: external engine arguments are not extracted.
        Assert.Null(t.FindAnnotation(ClickHouseAnnotationNames.ExternalEngineArguments));
    }

    [Fact]
    public async Task Scaffold_DictionariesSkipped_ByCurrentFilter()
    {
        await ResetAsync();

        await RawClickHouse.ExecuteAsync(Conn,
            "CREATE TABLE dict_source (id UInt64, label String) ENGINE = MergeTree() ORDER BY id");
        await RawClickHouse.ExecuteAsync(Conn, @"
            CREATE DICTIONARY engines_dict_lookup (id UInt64, label String)
            PRIMARY KEY id
            SOURCE(CLICKHOUSE(table 'dict_source'))
            LAYOUT(HASHED())
            LIFETIME(MIN 0 MAX 300)");

        var model = CreateFactory().Create(Conn, new DatabaseModelFactoryOptions());
        var names = model.Tables.Select(t => t.Name).ToHashSet();

        Assert.Contains("dict_source", names);

        // Pin: ClickHouseDatabaseModelFactory.cs:128 excludes engine='Dictionary' from the scan.
        Assert.DoesNotContain("engines_dict_lookup", names);
    }

    private async Task ResetAsync()
    {
        await RawClickHouse.ExecuteAsync(Conn,
            "DROP DICTIONARY IF EXISTS \"engines_dict_lookup\"");
        var rows = await RawClickHouse.RowsAsync(Conn,
            "SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE '.%'");
        foreach (var r in rows)
        {
            var name = (string)r["name"]!;
            var engine = (string?)r["engine"];
            var kind = engine is "View" or "MaterializedView" or "LiveView" ? "VIEW" : "TABLE";
            await RawClickHouse.ExecuteAsync(Conn, $"DROP {kind} IF EXISTS \"{name}\" SYNC");
        }
    }

    private static IDatabaseModelFactory CreateFactory()
    {
        var services = new ServiceCollection();
        new ClickHouseDesignTimeServices().ConfigureDesignTimeServices(services);
        return services.BuildServiceProvider().GetRequiredService<IDatabaseModelFactory>();
    }
}
