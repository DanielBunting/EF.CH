using EF.CH.Configuration;
using EF.CH.Infrastructure;
using Xunit;

namespace EF.CH.Tests.Cluster;

/// <summary>
/// Catches the silent regression where <see cref="ReadStrategy.Random"/> accidentally
/// returns a constant endpoint (e.g. due to a botched RNG seed or off-by-one in modulo).
/// The existing <see cref="ConnectionRoutingTests.ConnectionPool_Random_ReturnsRandomEndpoint"/>
/// only asserts <c>NotNull</c> on a single selection; this file pins distribution across
/// many selections.
/// </summary>
public class ConnectionPoolRandomDistributionTests
{
    [Fact]
    public void Random_NSelections_VisitsAllEndpoints()
    {
        // 3 endpoints, 300 selections. Even a heavily biased RNG would be statistically
        // overwhelmingly likely to hit each endpoint at least once in 300 trials.
        var hosts = new[] { "read1", "read2", "read3" };
        var pool = BuildPool(hosts.Select(h => $"{h}:8123").ToArray());

        var hits = new Dictionary<string, int>();
        foreach (var h in hosts) hits[h] = 0;

        for (int i = 0; i < 300; i++)
        {
            var conn = pool.GetConnection(ReadStrategy.Random);
            Assert.NotNull(conn);
            var host = ExtractHost(conn.ConnectionString);
            Assert.True(hits.ContainsKey(host),
                $"Random returned an endpoint not registered in the pool: '{host}'");
            hits[host]++;
        }

        // Every endpoint must have been hit at least once.
        foreach (var kv in hits)
        {
            Assert.True(kv.Value > 0, $"Endpoint '{kv.Key}' was never selected across 300 random calls.");
        }

        // Sanity bound: no endpoint should monopolise >85% of selections under uniform random.
        // Picked loose to avoid flakes on adverse RNG streaks; the test still catches a
        // strategy that collapses to a single endpoint (which would be 100%).
        var total = hits.Values.Sum();
        foreach (var kv in hits)
        {
            var share = kv.Value / (double)total;
            Assert.True(share < 0.85,
                $"Endpoint '{kv.Key}' got {share:P0} of selections — random distribution is degenerate.");
        }
    }

    [Fact]
    public void Random_SingleEndpoint_AlwaysReturnsThatEndpoint()
    {
        // Boundary case: the picker must not divide-by-zero or otherwise misbehave
        // when only one endpoint exists.
        var pool = BuildPool(new[] { "solo:8123" });

        for (int i = 0; i < 20; i++)
        {
            var conn = pool.GetConnection(ReadStrategy.Random);
            Assert.NotNull(conn);
            Assert.Equal("solo", ExtractHost(conn.ConnectionString));
        }
    }

    private static ClickHouseConnectionPool BuildPool(IReadOnlyList<string> endpoints)
    {
        var config = new ConnectionConfig
        {
            Database = "test",
            WriteEndpoint = "write:8123",
            ReadEndpoints = endpoints.ToList(),
            ReadStrategy = ReadStrategy.Random
        };
        var pool = new ClickHouseConnectionPool(config);
        foreach (var ep in endpoints)
            pool.AddEndpoint(ep);
        return pool;
    }

    private static string ExtractHost(string connectionString)
    {
        // Connection string is the standard "Host=host:port;Database=..." form. Pull
        // just the "host:port" part for hit-counting.
        foreach (var part in connectionString.Split(';'))
        {
            var kv = part.Split('=', 2);
            if (kv.Length == 2 && kv[0].Trim().Equals("Host", StringComparison.OrdinalIgnoreCase))
                return kv[1].Trim();
        }
        return connectionString;
    }
}
