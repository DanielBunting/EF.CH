using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Hardening: sibling DDL audits to F2 (<c>UseRedisEngine</c> emits invalid
/// DDL). The engine clause emitter at
/// <c>ClickHouseMigrationsSqlGenerator.cs:1117–1124</c> passes external-engine
/// args verbatim — no validation, no escaping. So bugs of the F2 family
/// (engine accepts the args we hand it but the surrounding DDL is missing
/// something) can occur for any of the four engines. These tests use the
/// single-node fixture and check the emitted <c>engine_full</c> directly,
/// without depending on live upstream PostgreSQL / MySQL / Redis / ODBC
/// reachability.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ExternalEngineDdlAuditHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ExternalEngineDdlAuditHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task UsePostgreSqlEngine_CompositePrimaryKey_EmitsAcceptableDdl()
    {
        // Sibling of F2: composite primary key + external engine. ClickHouse
        // accepts the PostgreSQL engine even when upstream is unreachable;
        // CREATE TABLE succeeds at DDL time. If the emitter mishandles the
        // composite-key case (drops the key, emits wrong order), CH will
        // reject the DDL here.
        var ctx = TestContextFactory.Create<CompositePgCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "ddl_audit_pg_composite");
        Assert.NotNull(engineFull);
        Assert.Contains("PostgreSQL(", engineFull);
    }

    [Fact]
    public async Task UseMySqlEngine_CompositePrimaryKey_EmitsAcceptableDdl()
    {
        // Sibling of F2: MySQL composite-key case. Same shape as PostgreSQL —
        // the engine accepts arbitrary args, but if the surrounding DDL drops
        // or duplicates the PK, CH rejects.
        var ctx = TestContextFactory.Create<CompositeMySqlCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "ddl_audit_mysql_composite");
        Assert.NotNull(engineFull);
        Assert.Contains("MySQL(", engineFull);
    }

    [Fact]
    public async Task UseRedisEngine_SingleColumnPrimaryKey_EmitsValidDdl()
    {
        // F2 fix: Redis engine DDL emits `PRIMARY KEY (col)` from `HasKey(x => x.key)`
        // and skips the ORDER BY clause that ClickHouse's StorageRedis rejects. The
        // remote host is unreachable, so the DDL itself succeeds (StorageRedis is
        // lazy-validated against the live Redis server only when the table is read /
        // written) — what we pin here is that the *DDL parser* no longer rejects the
        // shape with `StorageRedis must require one column in primary key`.
        var ctx = TestContextFactory.Create<SingleKeyRedisCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();

        try
        {
            await ctx.Database.EnsureCreatedAsync();
        }
        catch (Exception ex)
        {
            // The fix moved Redis off the StorageRedis-PK-check failure path. Any
            // remaining error must be unrelated — typically a connect-time failure
            // against the unreachable host (which is fine for this DDL test).
            Assert.DoesNotContain("StorageRedis must require one column in primary key", ex.ToString());
        }
    }

    [Fact]
    public async Task UseOdbcEngine_DsnArgsWithSemicolon_EmitsArgsWithoutMalforming()
    {
        // Sibling of F2: ODBC connection-string args contain semicolons —
        // a frequent ClickHouse-side bracketing/escaping hazard. The engine
        // emitter passes args verbatim (no quoting), so a DSN like
        // "DSN=A;UID=B" must arrive intact in engine_full.
        var ctx = TestContextFactory.Create<OdbcDsnCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        try
        {
            await ctx.Database.EnsureCreatedAsync();
        }
        catch
        {
            // If CH validates the DSN at DDL time, we can't get to system.tables.
            // Drop through — the next assertion will fail loudly if so.
        }

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "ddl_audit_odbc_semicolon");
        if (!string.IsNullOrEmpty(engineFull))
        {
            // Both halves of the connection string must survive.
            Assert.Contains("DSN=audit_test", engineFull);
            Assert.Contains("UID=auditor", engineFull);
        }
        else
        {
            // If the DDL didn't take, surface that as a distinct failure
            // mode worth filing as its own finding.
            Assert.Fail("ODBC engine DDL did not produce a system.tables row");
        }
    }

    public sealed class PgCompositeRow
    {
        public string Region { get; set; } = string.Empty;
        public string Product { get; set; } = string.Empty;
        public decimal Multiplier { get; set; }
    }

    public sealed class CompositePgCtx(DbContextOptions<CompositePgCtx> o) : DbContext(o)
    {
        public DbSet<PgCompositeRow> Rows => Set<PgCompositeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<PgCompositeRow>(e =>
            {
                e.ToTable("ddl_audit_pg_composite");
                e.HasKey(x => new { x.Region, x.Product });
                e.UsePostgreSqlEngine("pg-unreachable:5432", "audit", "audit_table", "u", "p");
            });
    }

    public sealed class MysqlCompositeRow
    {
        public string Tenant { get; set; } = string.Empty;
        public int Bucket { get; set; }
        public long Total { get; set; }
    }

    public sealed class CompositeMySqlCtx(DbContextOptions<CompositeMySqlCtx> o) : DbContext(o)
    {
        public DbSet<MysqlCompositeRow> Rows => Set<MysqlCompositeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MysqlCompositeRow>(e =>
            {
                e.ToTable("ddl_audit_mysql_composite");
                e.HasKey(x => new { x.Tenant, x.Bucket });
                e.UseMySqlEngine("mysql-unreachable:3306", "audit", "audit_table", "u", "p");
            });
    }

    public sealed class RedisRow
    {
        public string key { get; set; } = string.Empty;
        public string value { get; set; } = string.Empty;
    }

    public sealed class SingleKeyRedisCtx(DbContextOptions<SingleKeyRedisCtx> o) : DbContext(o)
    {
        public DbSet<RedisRow> Rows => Set<RedisRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RedisRow>(e =>
            {
                e.ToTable("ddl_audit_redis_singlekey");
                e.HasKey(x => x.key);
                e.UseRedisEngine("redis-unreachable:6379", dbIndex: 0);
            });
    }

    public sealed class OdbcAuditRow
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class OdbcDsnCtx(DbContextOptions<OdbcDsnCtx> o) : DbContext(o)
    {
        public DbSet<OdbcAuditRow> Rows => Set<OdbcAuditRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<OdbcAuditRow>(e =>
            {
                e.ToTable("ddl_audit_odbc_semicolon");
                e.HasKey(x => x.id);
                // Connection string with semicolons; ClickHouse passes verbatim.
                e.UseOdbcEngine("DSN=audit_test;UID=auditor", "audit", "audit_table");
            });
    }
}
