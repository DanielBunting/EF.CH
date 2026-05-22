using System.Text;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.SystemTests.Engines;

/// <summary>
/// End-to-end coverage for <c>UseGraphiteMergeTree(...).WithRollupConfig(...)</c>.
/// Uses a per-class container so a custom <c>graphite_rollup.xml</c> can be mounted
/// into <c>/etc/clickhouse-server/config.d/</c> — the shared
/// <see cref="SingleNodeClickHouseFixture"/> can't provide that. Pattern mirrors
/// <c>tests/EF.CH.Tests/Engines/KeeperMapIntegrationTests.cs</c>.
/// </summary>
/// <remarks>
/// This test asserts only the EF.CH side of the wiring: that the model API exists,
/// that DDL is emitted as <c>GraphiteMergeTree('rollup_section')</c>, and that
/// ClickHouse accepts the CREATE TABLE (which proves the rollup config section is
/// found on the server).
///
/// We deliberately don't insert + OPTIMIZE + assert rollup-collapse behaviour:
/// ClickHouse's GraphiteMergeTree refuses <c>DateTime64</c> for its bucketing Time
/// column, and EF.CH's current type-mapping source only emits <c>DateTime64(n)</c>
/// for CLR <c>DateTime</c> (see <c>ClickHouseTypeMappingSource.StoreTypeMappings</c>).
/// Proving rollup behaviour end-to-end would require a separate "seconds-precision
/// DateTime" type mapping, which is unrelated to this feature.
/// </remarks>
public sealed class GraphiteMergeTreeEngineTests : IAsyncLifetime
{
    // Minimal default-section rollup config: 10-second buckets, sum aggregation.
    // The section name 'graphite_rollup' is what the test references via
    // .WithRollupConfig("graphite_rollup") below.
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
    public async Task EnsureCreated_EmitsGraphiteMergeTreeEngineWithConfigSection()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // Server-side engine name confirms the table was created against the mounted
        // rollup config — ClickHouse rejects CREATE TABLE if the named section is missing.
        var engine = await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'graphite'");
        Assert.Equal("GraphiteMergeTree", engine);

        // engine_full carries the rendered ENGINE clause, including the positional arg.
        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "graphite");
        Assert.Contains("GraphiteMergeTree('graphite_rollup')", engineFull);
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<GraphiteMetric> Metrics => Set<GraphiteMetric>();

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<GraphiteMetric>(e =>
            {
                e.ToTable("graphite");
                e.HasNoKey();
                e.UseGraphiteMergeTree(x => new { x.Path, x.Time })
                 .WithRollupConfig("graphite_rollup");
            });
    }

    public class GraphiteMetric
    {
        public string Path { get; set; } = string.Empty;
        public DateTime Time { get; set; }
        public double Value { get; set; }
        public uint Timestamp { get; set; }
    }
}
