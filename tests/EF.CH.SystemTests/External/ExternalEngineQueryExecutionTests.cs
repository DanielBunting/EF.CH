using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Npgsql;
using StackExchange.Redis;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Live-query coverage for the four <c>Use&lt;X&gt;Engine</c> external engine builders.
/// <see cref="ExternalEngineFluentTests"/> only guarded that the methods exist; these tests
/// actually create a ClickHouse table with <c>ENGINE = &lt;X&gt;(...)</c> and exercise read/write
/// flow against a live upstream fixture (Postgres/MySQL/Redis/ODBC).
///
/// These engines map directly to ClickHouse DDL; there's no EF.CH-level read-only contract,
/// so writability depends on ClickHouse engine semantics, not EF.CH validation.
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class ExternalPostgresEngineTests
{
    private readonly PostgresFixture _fx;
    public ExternalPostgresEngineTests(PostgresFixture fx) => _fx = fx;

    [Fact]
    public async Task UsePostgreSqlEngine_SelectAll_ReturnsUpstreamRows()
    {
        await SeedPostgresAsync(
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        var customers = await ctx.Customers.OrderBy(c => c.id).ToListAsync();

        Assert.Equal(3, customers.Count);
        Assert.Equal("Alice", customers[0].name);
    }

    [Fact]
    public async Task UsePostgreSqlEngine_WithPredicate_FiltersRows()
    {
        await SeedPostgresAsync(
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        var filtered = await ctx.Customers
            .Where(c => c.id > 1)
            .OrderBy(c => c.id)
            .ToListAsync();

        Assert.Equal(2, filtered.Count);
        Assert.Equal("Bob", filtered[0].name);
        Assert.Equal("Charlie", filtered[1].name);
    }

    [Fact]
    public async Task UsePostgreSqlEngine_Insert_PropagatesToUpstream()
    {
        await SeedPostgresAsync((1, "Alice"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Customers.Add(new PgCustomer { id = 99, name = "Zoe" });
        await ctx.SaveChangesAsync();

        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT count(*) FROM customers WHERE id = 99 AND name = 'Zoe'", conn);
        var n = Convert.ToInt64(await cmd.ExecuteScalarAsync());
        Assert.Equal(1L, n);
    }

    private async Task SeedPostgresAsync(params (int id, string name)[] rows)
    {
        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using (var drop = new NpgsqlCommand("DROP TABLE IF EXISTS customers", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new NpgsqlCommand(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL)", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new NpgsqlCommand("INSERT INTO customers (id, name) VALUES (@i, @n)", conn);
            cmd.Parameters.AddWithValue("i", r.id);
            cmd.Parameters.AddWithValue("n", r.name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private PgEngineCtx CreateContext()
    {
        var hostAndPort = $"{_fx.PostgresHostAlias}:5432";
        return new PgEngineCtx(new DbContextOptionsBuilder<PgEngineCtx>()
            .UseClickHouse(_fx.ClickHouseConnectionString)
            .Options, hostAndPort, _fx.PostgresDatabase, _fx.PostgresUser, _fx.PostgresPassword);
    }

    public sealed class PgCustomer
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class PgEngineCtx(
        DbContextOptions<PgEngineCtx> options,
        string hostAndPort,
        string database,
        string user,
        string password) : DbContext(options)
    {
        private readonly string _hostAndPort = hostAndPort;
        private readonly string _database = database;
        private readonly string _user = user;
        private readonly string _password = password;

        public DbSet<PgCustomer> Customers => Set<PgCustomer>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<PgCustomer>(e =>
            {
                e.ToTable("ch_pg_customers");
                e.HasKey(x => x.id);
                e.UsePostgreSqlEngine(_hostAndPort, _database, "customers", _user, _password);
            });
        }
    }
}

[Collection(MySqlCollection.Name)]
public sealed class ExternalMySqlEngineTests
{
    private readonly MySqlFixture _fx;
    public ExternalMySqlEngineTests(MySqlFixture fx) => _fx = fx;

    [Fact]
    public async Task UseMySqlEngine_SelectAll_ReturnsUpstreamRows()
    {
        await SeedMySqlAsync(
            (1, "Widget"),
            (2, "Gadget"),
            (3, "Gizmo"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        var products = await ctx.Products.OrderBy(p => p.id).ToListAsync();

        Assert.Equal(3, products.Count);
        Assert.Equal("Widget", products[0].name);
    }

    [Fact]
    public async Task UseMySqlEngine_WithPredicate_FiltersRows()
    {
        await SeedMySqlAsync((1, "Widget"), (2, "Gadget"), (3, "Gizmo"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        var filtered = await ctx.Products
            .Where(p => p.id >= 2)
            .OrderBy(p => p.id)
            .ToListAsync();

        Assert.Equal(2, filtered.Count);
    }

    [Fact]
    public async Task UseMySqlEngine_Insert_PropagatesToUpstream()
    {
        await SeedMySqlAsync((1, "Widget"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Products.Add(new MySqlProduct { id = 99, name = "Sprocket" });
        await ctx.SaveChangesAsync();

        await using var conn = new MySqlConnection(_fx.MySqlConnectionString);
        await conn.OpenAsync();
        await using var cmd = new MySqlCommand("SELECT count(*) FROM products WHERE id = 99 AND name = 'Sprocket'", conn);
        var n = Convert.ToInt64(await cmd.ExecuteScalarAsync());
        Assert.Equal(1L, n);
    }

    private async Task SeedMySqlAsync(params (int id, string name)[] rows)
    {
        await using var conn = new MySqlConnection(_fx.MySqlConnectionString);
        await conn.OpenAsync();
        await using (var drop = new MySqlCommand("DROP TABLE IF EXISTS products", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new MySqlCommand(
            "CREATE TABLE products (id INT PRIMARY KEY, name VARCHAR(255) NOT NULL)", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new MySqlCommand("INSERT INTO products (id, name) VALUES (@i, @n)", conn);
            cmd.Parameters.AddWithValue("@i", r.id);
            cmd.Parameters.AddWithValue("@n", r.name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private MySqlEngineCtx CreateContext()
    {
        return new MySqlEngineCtx(new DbContextOptionsBuilder<MySqlEngineCtx>()
            .UseClickHouse(_fx.ClickHouseConnectionString)
            .Options,
            $"{_fx.MySqlHostAlias}:3306", _fx.MySqlDatabase, _fx.MySqlUser, _fx.MySqlPassword);
    }

    public sealed class MySqlProduct
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class MySqlEngineCtx(
        DbContextOptions<MySqlEngineCtx> options,
        string hostAndPort,
        string database,
        string user,
        string password) : DbContext(options)
    {
        private readonly string _hostAndPort = hostAndPort;
        private readonly string _database = database;
        private readonly string _user = user;
        private readonly string _password = password;

        public DbSet<MySqlProduct> Products => Set<MySqlProduct>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<MySqlProduct>(e =>
            {
                e.ToTable("ch_mysql_products");
                e.HasKey(x => x.id);
                e.UseMySqlEngine(_hostAndPort, _database, "products", _user, _password);
            });
        }
    }
}

[Collection(RedisCollection.Name)]
public sealed class ExternalRedisEngineTests
{
    private readonly RedisFixture _fx;
    public ExternalRedisEngineTests(RedisFixture fx) => _fx = fx;

    /// <summary>
    /// The ClickHouse Redis engine reads values as RowBinary, which StackExchange.Redis
    /// doesn't natively write — same constraint that <see cref="RedisExternalEntityTests"/>
    /// hits. This test pins SQL/DDL generation: the entity creates a table with
    /// <c>ENGINE = Redis(...)</c> and the host/port from configuration is rendered into it.
    /// </summary>
    [Fact]
    public async Task UseRedisEngine_TableCreated_WithExpectedEngineClause()
    {
        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        await using var conn = new ClickHouse.Driver.ADO.ClickHouseConnection(_fx.ClickHouseConnectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            "SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'ch_redis_lookup'";
        var engineFull = (string?)await cmd.ExecuteScalarAsync();
        Assert.NotNull(engineFull);
        Assert.Contains("Redis(", engineFull);
        Assert.Contains(_fx.RedisHostAlias, engineFull);
    }

    [Fact]
    public async Task UseRedisEngine_FixtureReachable_SmokeCheck()
    {
        // Companion smoke check that the upstream Redis is healthy — mirrors
        // RedisExternalEntityTests' pattern. Pins that the fixture wiring is alive.
        var redis = await ConnectionMultiplexer.ConnectAsync(_fx.RedisConnectionString);
        var db = redis.GetDatabase();
        await db.StringSetAsync("smoke", "ok");
        var pong = await db.StringGetAsync("smoke");
        Assert.Equal("ok", (string?)pong);
    }

    private RedisEngineCtx CreateContext()
    {
        return new RedisEngineCtx(new DbContextOptionsBuilder<RedisEngineCtx>()
            .UseClickHouse(_fx.ClickHouseConnectionString)
            .Options,
            $"{_fx.RedisHostAlias}:{_fx.RedisInternalPort}");
    }

    public sealed class RedisLookup
    {
        public string key { get; set; } = string.Empty;
        public string value { get; set; } = string.Empty;
    }

    public sealed class RedisEngineCtx(
        DbContextOptions<RedisEngineCtx> options,
        string hostAndPort) : DbContext(options)
    {
        private readonly string _hostAndPort = hostAndPort;

        public DbSet<RedisLookup> Lookups => Set<RedisLookup>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<RedisLookup>(e =>
            {
                e.ToTable("ch_redis_lookup");
                e.HasKey(x => x.key);
                e.UseRedisEngine(_hostAndPort, dbIndex: 0);
            });
        }
    }
}

[Collection(OdbcMsSqlCollection.Name)]
public sealed class ExternalOdbcEngineTests
{
    private readonly OdbcMsSqlFixture _fx;
    public ExternalOdbcEngineTests(OdbcMsSqlFixture fx) => _fx = fx;

    // OdbcMsSqlFixture now installs unixodbc + tdsodbc into the ClickHouse container
    // at init time (FreeTDS works on both amd64 and arm64), so the live ODBC path is
    // exercised here rather than skipped.

    [Fact]
    public async Task UseOdbcEngine_SelectAll_ReturnsUpstreamRows()
    {
        await SeedMsSqlAsync((1, "First"), (2, "Second"), (3, "Third"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        var rows = await ctx.Items.OrderBy(r => r.id).ToListAsync();
        Assert.Equal(3, rows.Count);
        Assert.Equal("First", rows[0].name);
    }

    [Fact]
    public async Task UseOdbcEngine_Insert_PropagatesToUpstream()
    {
        await SeedMsSqlAsync((1, "First"));

        await using var ctx = CreateContext();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Items.Add(new OdbcItem { id = 99, name = "Inserted" });
        await ctx.SaveChangesAsync();

        await using var conn = new Microsoft.Data.SqlClient.SqlConnection(_fx.MsSqlConnectionString);
        await conn.OpenAsync();
        await using var cmd = new Microsoft.Data.SqlClient.SqlCommand(
            "SELECT count(*) FROM items WHERE id = 99 AND name = 'Inserted'", conn);
        var n = Convert.ToInt64(await cmd.ExecuteScalarAsync());
        Assert.Equal(1L, n);
    }

    private async Task SeedMsSqlAsync(params (int id, string name)[] rows)
    {
        await using var conn = new Microsoft.Data.SqlClient.SqlConnection(_fx.MsSqlConnectionString);
        await conn.OpenAsync();
        await using (var drop = new Microsoft.Data.SqlClient.SqlCommand(
            "IF OBJECT_ID('items', 'U') IS NOT NULL DROP TABLE items", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new Microsoft.Data.SqlClient.SqlCommand(
            "CREATE TABLE items (id INT PRIMARY KEY, name NVARCHAR(255) NOT NULL)", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new Microsoft.Data.SqlClient.SqlCommand(
                "INSERT INTO items (id, name) VALUES (@i, @n)", conn);
            cmd.Parameters.AddWithValue("@i", r.id);
            cmd.Parameters.AddWithValue("@n", r.name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private OdbcEngineCtx CreateContext()
    {
        // FreeTDS reads UID/PWD from the connection string, not from odbc.ini —
        // the bridge passes the connection string to nanodbc verbatim, so creds
        // must travel with it. ClickHouse's BAD_ODBC_CONNECTION_STRING validator
        // also requires values containing special characters (like '!') to be
        // wrapped in braces.
        var connStr = $"DSN={_fx.DsnName};UID=sa;PWD={{{_fx.MsSqlPassword}}}";
        return new OdbcEngineCtx(new DbContextOptionsBuilder<OdbcEngineCtx>()
            .UseClickHouse(_fx.ClickHouseConnectionString)
            .Options,
            connStr, _fx.MsSqlDatabase);
    }

    public sealed class OdbcItem
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class OdbcEngineCtx(
        DbContextOptions<OdbcEngineCtx> options,
        string connectionString,
        string database) : DbContext(options)
    {
        private readonly string _connectionString = connectionString;
        private readonly string _database = database;

        public DbSet<OdbcItem> Items => Set<OdbcItem>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<OdbcItem>(e =>
            {
                e.ToTable("ch_odbc_items");
                e.HasKey(x => x.id);
                e.UseOdbcEngine(_connectionString, _database, "items");
            });
        }
    }
}
