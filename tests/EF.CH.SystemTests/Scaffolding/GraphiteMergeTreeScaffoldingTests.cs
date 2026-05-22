using System.Text;
using EF.CH.Design.Internal;
using EF.CH.Metadata;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore.Scaffolding;
using Microsoft.Extensions.DependencyInjection;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.SystemTests.Scaffolding;

/// <summary>
/// Round-trip pin: a GraphiteMergeTree table created via raw DDL must scaffold back
/// with the <see cref="ClickHouseAnnotationNames.GraphiteConfigSection"/> annotation
/// populated. Pins the propagation step added in
/// <c>ClickHouseDatabaseModelFactory.ApplyEngineAnnotations</c>, mirroring how
/// <c>SignColumn</c> / <c>VersionColumn</c> are propagated for Collapsing /
/// VersionedCollapsing / Replacing.
/// </summary>
/// <remarks>
/// Uses a per-class container so a custom <c>graphite_rollup.xml</c> can be mounted
/// (the shared <see cref="SingleNodeClickHouseFixture"/> doesn't carry this config).
/// </remarks>
public sealed class GraphiteMergeTreeScaffoldingTests : IAsyncLifetime
{
    private const string GraphiteRollupConfig = """
        <clickhouse>
            <graphite_rollup>
                <default>
                    <function>sum</function>
                    <retention>
                        <age>0</age>
                        <precision>10</precision>
                    </retention>
                </default>
            </graphite_rollup>
        </clickhouse>
        """;

    private readonly ClickHouseContainer _container = new ClickHouseBuilder()
        .WithImage(ClusterConfigTemplates.ClickHouseImage)
        .WithResourceMapping(
            Encoding.UTF8.GetBytes(GraphiteRollupConfig),
            "/etc/clickhouse-server/config.d/graphite_rollup.xml")
        .Build();

    public async Task InitializeAsync() => await _container.StartAsync();

    public async Task DisposeAsync() => await _container.DisposeAsync();

    private string Conn => _container.GetConnectionString();

    [Fact]
    public async Task Scaffold_GraphiteMergeTreeTable_PreservesEngineAndConfigSection()
    {
        await RawClickHouse.ExecuteAsync(Conn, @"
            CREATE TABLE graphite_metrics (
                Path String,
                Time DateTime,
                Value Float64,
                Timestamp UInt32
            )
            ENGINE = GraphiteMergeTree('graphite_rollup')
            ORDER BY (Path, Time)");

        var model = CreateFactory().Create(Conn, new DatabaseModelFactoryOptions());
        var t = model.Tables.Single(x => x.Name == "graphite_metrics");

        Assert.Equal("GraphiteMergeTree", t[ClickHouseAnnotationNames.Engine]);
        Assert.Equal("graphite_rollup", t[ClickHouseAnnotationNames.GraphiteConfigSection]);

        var orderBy = t[ClickHouseAnnotationNames.OrderBy] as string[];
        Assert.NotNull(orderBy);
        Assert.Equal(new[] { "Path", "Time" }, orderBy);
    }

    private static IDatabaseModelFactory CreateFactory()
    {
        var services = new ServiceCollection();
        new ClickHouseDesignTimeServices().ConfigureDesignTimeServices(services);
        return services.BuildServiceProvider().GetRequiredService<IDatabaseModelFactory>();
    }
}
