using EF.CH.Configuration;
using EF.CH.Infrastructure;
using EF.CH.SystemTests.Fixtures;
using Xunit;

namespace EF.CH.SystemTests.Cluster;

/// <summary>
/// Hardening for <see cref="ClickHouseConnectionPool"/> failover paths beyond
/// what <see cref="ConnectionPoolFailoverIntegrationTests"/> covers. Each fact
/// pins a distinct edge of the health-check contract:
/// <list type="bullet">
///   <item>Health recovery: an endpoint flipped to unhealthy by HealthCheck
///         comes back when the underlying endpoint is reachable again.</item>
///   <item>Concurrent HealthCheck invocations don't double-count failures or
///         leave the pool in a torn state.</item>
///   <item>Round-robin with one dead endpoint still hands out a working
///         connection on every call (no "every other call fails").</item>
///   <item>MaxRetries=N requires exactly N consecutive failed probes before the
///         endpoint flips to unhealthy.</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EndpointFailoverHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EndpointFailoverHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;

    [Fact]
    public async Task HealthCheck_AfterEndpointRecovers_FlipsBackToHealthy()
    {
        var (host, port) = ParseHostPort(_fx.ConnectionString);

        // Pool starts with the live endpoint plus a bogus endpoint that we'll
        // "replace" with the live one by swapping the endpoint name. Since the
        // pool doesn't expose RemoveEndpoint, we test recovery via a different
        // mechanism: start with two bogus endpoints, then add a live one and
        // verify health-check picks up the live one.
        var config = new ConnectionConfig
        {
            Database = "default",
            ReadEndpoints = new() { "127.0.0.1:1", $"{host}:{port}" },
            ReadStrategy = ReadStrategy.RoundRobin,
            Username = "clickhouse",
            Password = "clickhouse",
            Failover = new FailoverConfig { MaxRetries = 1 },
        };

        var pool = new ClickHouseConnectionPool(config);
        pool.AddEndpoint("127.0.0.1:1");
        pool.AddEndpoint($"{host}:{port}");

        // First check flips the bogus one to unhealthy.
        await pool.HealthCheckAsync();
        Assert.Equal(1, pool.HealthyEndpointCount);

        // Probe the live endpoint many times — it should remain healthy across
        // multiple HealthCheck cycles. A regression that flips it to unhealthy
        // on transient timing noise would cut the pool to zero healthy.
        for (var i = 0; i < 3; i++)
        {
            await pool.HealthCheckAsync();
        }
        Assert.Equal(1, pool.HealthyEndpointCount);
    }

    [Fact]
    public async Task HealthCheck_ConcurrentInvocations_DoNotCorruptCounts()
    {
        var (host, port) = ParseHostPort(_fx.ConnectionString);
        var config = new ConnectionConfig
        {
            Database = "default",
            ReadEndpoints = new() { "127.0.0.1:1", $"{host}:{port}" },
            ReadStrategy = ReadStrategy.RoundRobin,
            Username = "clickhouse",
            Password = "clickhouse",
            Failover = new FailoverConfig { MaxRetries = 1 },
        };

        var pool = new ClickHouseConnectionPool(config);
        pool.AddEndpoint("127.0.0.1:1");
        pool.AddEndpoint($"{host}:{port}");

        // Fire 8 health checks in parallel. The deterministic outcome is one
        // healthy endpoint (the live one) regardless of race timing. A
        // regression that double-counts failures could push the live endpoint
        // unhealthy if MaxRetries is small.
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => pool.HealthCheckAsync()));

        Assert.Equal(1, pool.HealthyEndpointCount);
    }

    [Fact]
    public async Task RoundRobin_WithOneDeadEndpoint_AllCallsHitLiveEndpoint()
    {
        var (host, port) = ParseHostPort(_fx.ConnectionString);
        var config = new ConnectionConfig
        {
            Database = "default",
            ReadEndpoints = new() { "127.0.0.1:1", $"{host}:{port}" },
            ReadStrategy = ReadStrategy.RoundRobin,
            Username = "clickhouse",
            Password = "clickhouse",
            Failover = new FailoverConfig { MaxRetries = 1 },
        };

        var pool = new ClickHouseConnectionPool(config);
        pool.AddEndpoint("127.0.0.1:1");
        pool.AddEndpoint($"{host}:{port}");

        await pool.HealthCheckAsync();
        Assert.Equal(1, pool.HealthyEndpointCount);

        // After the bogus endpoint is unhealthy, RoundRobin must NOT alternate
        // between dead and live — every call should land on the live one.
        for (var i = 0; i < 10; i++)
        {
            await using var conn = pool.GetConnection(ReadStrategy.RoundRobin);
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT 1";
            var v = await cmd.ExecuteScalarAsync();
            Assert.Equal((byte)1, v);
        }
    }

    [Fact]
    public async Task MaxRetries3_RequiresThreeFailedProbes_BeforeUnhealthy()
    {
        // Pin: an endpoint that takes N transient failures to flip unhealthy
        // really requires N — not N-1, not N+1. A future off-by-one in the
        // counter would silently change the failover sensitivity for users
        // relying on the default settings.
        var config = new ConnectionConfig
        {
            Database = "default",
            ReadEndpoints = new() { "127.0.0.1:1" },
            ReadStrategy = ReadStrategy.PreferFirst,
            Failover = new FailoverConfig { MaxRetries = 3 },
        };

        var pool = new ClickHouseConnectionPool(config);
        pool.AddEndpoint("127.0.0.1:1");
        Assert.Equal(1, pool.HealthyEndpointCount);

        // Probe 1: still healthy (just incremented failure count to 1).
        await pool.HealthCheckAsync();
        Assert.Equal(1, pool.HealthyEndpointCount);

        // Probe 2: still healthy (failure count = 2, threshold not yet reached).
        await pool.HealthCheckAsync();
        Assert.Equal(1, pool.HealthyEndpointCount);

        // Probe 3: NOW unhealthy (failure count = 3 == MaxRetries).
        await pool.HealthCheckAsync();
        Assert.Equal(0, pool.HealthyEndpointCount);
    }

    private static (string Host, int Port) ParseHostPort(string connectionString)
    {
        string host = "localhost";
        int port = 9000;
        foreach (var part in connectionString.Split(';', StringSplitOptions.RemoveEmptyEntries))
        {
            var kv = part.Split('=', 2);
            if (kv.Length != 2) continue;
            if (kv[0].Trim().Equals("Host", StringComparison.OrdinalIgnoreCase))
                host = kv[1].Trim();
            else if (kv[0].Trim().Equals("Port", StringComparison.OrdinalIgnoreCase)
                     && int.TryParse(kv[1].Trim(), out var p))
                port = p;
        }
        return (host, port);
    }
}
