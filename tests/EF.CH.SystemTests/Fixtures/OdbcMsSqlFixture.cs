using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Networks;
using Testcontainers.ClickHouse;
using Testcontainers.MsSql;
using Xunit;

namespace EF.CH.SystemTests.Fixtures;

/// <summary>
/// Co-located ClickHouse + MSSQL pair with the unixODBC driver, FreeTDS DSN, and
/// version-matched <c>clickhouse-odbc-bridge</c> binary baked into the ClickHouse
/// container, so ODBC engine tests reach MSSQL by alias.
///
/// <para>Current status (2026-05-13): the fixture wiring is complete (driver + bridge
/// + DSN credentials all install cleanly), but the spawned <c>clickhouse-odbc-bridge</c>
/// process never opens its HTTP listener under Docker, producing "Connection refused"
/// on every <c>odbc()</c> query. The bridge starts and stays alive, but its empty
/// stdout/stderr suggests an environmental issue (likely a missing capability or
/// seccomp restriction on the bridge's <c>Poco::Net::SocketImpl</c>). Live ODBC tests
/// in <c>ExternalOdbcEngineTests</c> currently fail at this hop. The
/// <see cref="DumpOdbcBridgeLogAsync"/> helper exists for future debugging.</para>
/// </summary>
public sealed class OdbcMsSqlFixture : IAsyncLifetime
{
    private readonly string _token = Guid.NewGuid().ToString("N")[..8];
    private INetwork? _network;
    private MsSqlContainer? _mssql;
    private ClickHouseContainer? _clickhouse;

    public string MsSqlHostAlias { get; private set; } = "";
    public string MsSqlPassword => "Yukon!Pass1";
    public string MsSqlDatabase => "tempdb";
    public string DsnName => "MSSQLDSN";

    public string MsSqlConnectionString => _mssql!.GetConnectionString();
    public string ClickHouseConnectionString => _clickhouse!.GetConnectionString();

    public async Task InitializeAsync()
    {
        _network = new NetworkBuilder().WithName($"efch-odbc-{_token}").Build();
        await _network.CreateAsync();

        MsSqlHostAlias = $"mssql-{_token}";

        _mssql = new MsSqlBuilder()
            .WithNetwork(_network)
            .WithNetworkAliases(MsSqlHostAlias)
            .WithHostname(MsSqlHostAlias)
            .WithPassword(MsSqlPassword)
            .Build();

        // ClickHouse runs as `clickhouse`; we need to install unixodbc + freetds and write the DSN
        // before clickhouse-server starts. Easiest reliable path: bake an init script that runs as
        // root on container start. Use entrypoint override via WithEntrypoint isn't easy with the
        // ClickHouseBuilder, so instead mount /etc/odbc.ini and /etc/odbcinst.ini and pre-install
        // the driver via an apt setup step in a custom command.
        // Driver path differs by architecture: amd64 → x86_64-linux-gnu,
        // arm64 → aarch64-linux-gnu. Pre-baking the wrong path makes
        // clickhouse-odbc-bridge exit with code 88 (driver load failed).
        var arch = System.Runtime.InteropServices.RuntimeInformation.OSArchitecture
            == System.Runtime.InteropServices.Architecture.Arm64
            ? "aarch64-linux-gnu"
            : "x86_64-linux-gnu";

        var odbcInst = Encoding.UTF8.GetBytes($@"
[FreeTDS]
Description=FreeTDS Driver
Driver=/usr/lib/{arch}/odbc/libtdsodbc.so
");
        // Bake credentials into the DSN so ClickHouse's ODBC engine — which only
        // passes the DSN name to the bridge, not user/pass — can authenticate.
        var odbc = Encoding.UTF8.GetBytes($@"
[{DsnName}]
Driver=FreeTDS
Server={MsSqlHostAlias}
Port=1433
Database={MsSqlDatabase}
TDS_Version=7.4
UID=sa
PWD={MsSqlPassword}
");

        // The packages.clickhouse.com stable repo only publishes clickhouse-odbc-bridge
        // up through the 25.1.x line. Bridge and server must match, so pin this fixture
        // (and only this fixture) to a 25.1 server image rather than the suite-wide
        // ClusterConfigTemplates.ClickHouseImage (25.6). The rest of the test suite
        // continues to use the newer image.
        _clickhouse = new ClickHouseBuilder()
            .WithImage("clickhouse/clickhouse-server:25.1.5.31")
            .WithNetwork(_network)
            .WithResourceMapping(odbcInst, "/etc/odbcinst.ini")
            .WithResourceMapping(odbc, "/etc/odbc.ini")
            .WithBindMount("/dev/null", "/dev/null") // no-op, anchor for layered config
            .Build();

        await Task.WhenAll(_mssql.StartAsync(), _clickhouse.StartAsync());

        // Install unixodbc + tdsodbc inside the ClickHouse container so the
        // odbc-bridge can actually resolve the FreeTDS driver referenced by
        // /etc/odbcinst.ini. FreeTDS is available on both amd64 and arm64, so
        // this works on all CI runners (unlike Microsoft's official MSSQL driver
        // which is amd64-only).
        // Install the ODBC driver (FreeTDS) plus the matching clickhouse-odbc-bridge
        // package. The image is pinned to 25.1.5.31 specifically because that's the
        // newest version where the server image and the published odbc-bridge deb
        // line up on packages.clickhouse.com.
        var install = await _clickhouse.ExecAsync(new[]
        {
            "bash", "-c",
            "set -e; " +
            "SERVER_VER=$(clickhouse-server --version 2>/dev/null | grep -oE '[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+' | head -1); " +
            "echo \"detected server version: $SERVER_VER\"; " +
            "DEBIAN_FRONTEND=noninteractive apt-get update -y && " +
            "DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends " +
            "-o Dpkg::Options::=--force-confold -o Dpkg::Options::=--force-confdef " +
            "unixodbc tdsodbc clickhouse-odbc-bridge=${SERVER_VER}"
        });
        if (install.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"Failed to install unixodbc/tdsodbc inside the ClickHouse container " +
                $"(exit {install.ExitCode}):\nSTDOUT:\n{install.Stdout}\nSTDERR:\n{install.Stderr}");
        }

        // Verify the FreeTDS .so is actually where odbcinst.ini says it is, that
        // the linker can resolve it, and that the DSN connects to MSSQL via isql.
        // If isql works but clickhouse-odbc-bridge later fails, the issue is in
        // the bridge wiring rather than the driver/DSN.
        var verify = await _clickhouse.ExecAsync(new[]
        {
            "bash", "-c",
            $"echo '---file---'; ls -la /usr/lib/{arch}/odbc/libtdsodbc.so; " +
            "echo '---ldd---'; ldd /usr/lib/" + arch + "/odbc/libtdsodbc.so 2>&1 | head -20; " +
            "echo '---odbc.ini---'; cat /etc/odbc.ini; " +
            "echo '---odbcinst.ini---'; cat /etc/odbcinst.ini; " +
            "echo '---isql---'; " +
            "echo 'SELECT 1' | isql -v " + DsnName + " sa '" + MsSqlPassword + "' 2>&1 | head -20"
        });
        // Always log diagnostics; failure path raises with this in the message.
        Console.WriteLine($"[OdbcMsSqlFixture] verify stdout:\n{verify.Stdout}");
        Console.WriteLine($"[OdbcMsSqlFixture] verify stderr:\n{verify.Stderr}");

        if (verify.ExitCode != 0 || !verify.Stdout.Contains("libtdsodbc.so", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"FreeTDS .so not found (exit {verify.ExitCode}):\n{verify.Stdout}\n{verify.Stderr}");
        }
    }

    /// <summary>
    /// Diagnostic helper: dumps every clickhouse-odbc-bridge log file and any
    /// odbc-bridge entries in the main server log so callers can see *why* a
    /// failing <c>odbc()</c> call returned the opaque
    /// "Child process exited with return code 88" error.
    /// </summary>
    public async Task DumpOdbcBridgeLogAsync()
    {
        if (_clickhouse is null) return;
        var dump = await _clickhouse.ExecAsync(new[]
        {
            "bash", "-c",
            "echo '---bridge --help---'; " +
            "/usr/bin/clickhouse-odbc-bridge --help 2>&1 | head -60; " +
            "echo '---bridge running as clickhouse user, all output to stdout---'; " +
            "su -s /bin/bash clickhouse -c 'cd /tmp && /usr/bin/clickhouse-odbc-bridge " +
            "--http-port 19019 --listen-host 127.0.0.1' > /tmp/b.log 2>&1 & " +
            "BPID=$!; sleep 3; " +
            "echo \"alive=$(kill -0 $BPID 2>/dev/null && echo yes || echo no)\"; " +
            "echo '--- /proc/$BPID/status ---'; cat /proc/$BPID/status 2>/dev/null | head -8; " +
            "echo '--- listening sockets ---'; ss -tln 2>/dev/null || cat /proc/net/tcp | awk 'NR>1{print $2}' | head -20; " +
            "echo '--- log file ---'; cat /tmp/b.log; " +
            "kill $BPID 2>/dev/null"
        });
        Console.WriteLine($"[OdbcMsSqlFixture] bridge diagnostic:\n{dump.Stdout}\n{dump.Stderr}");
    }

    public async Task DisposeAsync()
    {
        if (_clickhouse is not null) try { await _clickhouse.DisposeAsync(); } catch { }
        if (_mssql is not null) try { await _mssql.DisposeAsync(); } catch { }
        if (_network is not null) try { await _network.DeleteAsync(); } catch { }
    }
}
