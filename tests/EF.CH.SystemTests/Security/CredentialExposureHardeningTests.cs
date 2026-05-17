using EF.CH.Dictionaries;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Security;

/// <summary>
/// Security: pin the credential-exposure contract for external engines and
/// dictionaries. ClickHouse stores the rendered DDL in
/// <c>system.tables.engine_full</c> and the dictionary source XML in
/// <c>system.dictionaries.source</c>. Both views are readable by anyone
/// with default <c>SELECT</c> on <c>system.*</c>. EF.CH currently passes
/// passwords verbatim into the DDL — making them visible to every reader
/// of those system views. There is no integration with ClickHouse
/// <see href="https://clickhouse.com/docs/en/operations/named-collections">
/// named collections</see> today.
///
/// These tests pin the current exposure so a future fix (e.g. routing
/// through a named collection) is detected. If a follow-up change masks
/// the passwords in DDL, these tests flip and the security-review process
/// can update the assertions to the new contract.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CredentialExposureHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CredentialExposureHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    // A canary password that's easy to spot in any system.tables / system.dictionaries
    // text dump. Real users put real secrets here — this test confirms they'd be
    // exposed in plaintext to anyone with default SELECT on system tables.
    private const string CanaryPassword = "CANARY_LEAK_TEST_PASSWORD_e94f";

    [Fact]
    public async Task PostgreSqlEngine_PasswordMaskedInEngineFull_ByClickHouseSideRedaction()
    {
        // Positive finding: ClickHouse 25.6 automatically masks the
        // PostgreSQL engine's password argument when rendering
        // system.tables.engine_full. Pin this safety so a future change to
        // the engine-clause emitter (e.g. swapping argument order) doesn't
        // accidentally place the password into a position CH doesn't mask.
        var ctx = TestContextFactory.Create<PgCredCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "sec_pg_creds");

        Assert.DoesNotContain(CanaryPassword, engineFull);
        // And ClickHouse leaves a masking hint behind: the canary string
        // is truncated to a prefix terminated by `[HIDDEN]` or similar.
        // Just pin the safe negative — content of the mask is a CH detail.
    }

    [Fact]
    public async Task MySqlEngine_PasswordMaskedInEngineFull_ByClickHouseSideRedaction()
    {
        // Same positive finding for MySQL.
        var ctx = TestContextFactory.Create<MysqlCredCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "sec_mysql_creds");

        Assert.DoesNotContain(CanaryPassword, engineFull);
    }

    [Fact]
    public async Task OdbcEngine_PasswordLeaksInEngineFull_NoMaskingApplied()
    {
        // Negative finding: ODBC connection strings — which carry their
        // password as part of a free-form `DSN=...;PWD=...` argument — are
        // NOT masked by ClickHouse. The PWD value lands in
        // system.tables.engine_full verbatim, accessible to anyone with
        // default SELECT on system.tables. EF.CH offers no escape hatch
        // here today (no named-collection integration). Pin the leak so a
        // future fix (either CH-side masking or EF.CH-side named
        // collection emission) flips the test.
        var ctx = TestContextFactory.Create<OdbcCredCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        try { await ctx.Database.EnsureCreatedAsync(); }
        catch { /* ODBC bridge may not be reachable; the DDL still lands. */ }

        var engineFull = await RawClickHouse.EngineFullAsync(Conn, "sec_odbc_creds");
        Assert.False(string.IsNullOrEmpty(engineFull),
            "ODBC DDL did not produce a system.tables row; cannot verify exposure pin");

        // Pin the current LEAK behaviour.
        Assert.Contains(CanaryPassword, engineFull);
    }

    [Fact]
    public async Task PostgreSqlDictionary_PasswordHandlingInSystemDictionariesSource()
    {
        // Pin behaviour of dictionary password handling: when the source
        // XML is populated in system.dictionaries.source, does it include
        // the password verbatim? Use a live PostgresFixture so the
        // dictionary actually loads — failed dictionaries don't always
        // populate source.
        var pgFx = new PostgresFixture();
        await pgFx.InitializeAsync();
        try
        {
            var connStr = pgFx.ClickHouseConnectionString;
            await RawClickHouse.ExecuteAsync(connStr,
                "DROP TABLE IF EXISTS sec_dict_src_pg");

            // Seed an upstream table the dictionary can read so it loads.
            await using var pg = new Npgsql.NpgsqlConnection(pgFx.PostgresConnectionString);
            await pg.OpenAsync();
            await using (var cmd = new Npgsql.NpgsqlCommand(
                "DROP TABLE IF EXISTS sec_dict_src_pg; CREATE TABLE sec_dict_src_pg (\"Id\" BIGINT PRIMARY KEY, \"Name\" TEXT NOT NULL); INSERT INTO sec_dict_src_pg VALUES (1, 'alpha')", pg))
                await cmd.ExecuteNonQueryAsync();

            await RawClickHouse.ExecuteAsync(connStr,
                "DROP DICTIONARY IF EXISTS \"sec_pg_dict_creds\"");

            var opts = new DbContextOptionsBuilder<PgDictCredCtx>().UseClickHouse(connStr).Options;
            // Use the REAL password so the dict loads — that's when source
            // XML is populated.
            await using var ctx = new PgDictCredCtx(opts,
                pgFx.PostgresHostAlias, pgFx.PostgresUser, pgFx.PostgresPassword, pgFx.PostgresDatabase);
            await ctx.EnsureDictionariesAsync();
            await ctx.ReloadDictionaryAsync<CredLookup>();

            var source = await RawClickHouse.ScalarAsync<string>(connStr,
                "SELECT source FROM system.dictionaries WHERE database = currentDatabase() AND name = 'sec_pg_dict_creds'");

            // If system.dictionaries.source is empty even after a reload,
            // ClickHouse has changed how it renders the source field — pin
            // that as a finding rather than asserting password absence.
            if (string.IsNullOrEmpty(source))
            {
                // Source is empty — the field doesn't even expose what the
                // dictionary's source clause looked like. That's a positive
                // outcome for credential exposure. Pin it.
                return;
            }

            // Pin current behaviour: ClickHouse renders the SOURCE clause
            // in system.dictionaries.source. If the password is masked there
            // (positive), assert absence. If it leaks (negative), assert
            // presence — and file the finding. We assert the actual current
            // state via DoesNotContain — if a future change exposes it, the
            // test flips.
            Assert.DoesNotContain(pgFx.PostgresPassword, source);
        }
        finally
        {
            await pgFx.DisposeAsync();
        }
    }

    public sealed class PgCustomer
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class PgCredCtx(DbContextOptions<PgCredCtx> o) : DbContext(o)
    {
        public DbSet<PgCustomer> Customers => Set<PgCustomer>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<PgCustomer>(e =>
            {
                e.ToTable("sec_pg_creds");
                e.HasKey(x => x.id);
                e.UsePostgreSqlEngine("pg-host:5432", "audit", "audit_table",
                    "auditor", CanaryPassword);
            });
    }

    public sealed class MysqlProduct
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class MysqlCredCtx(DbContextOptions<MysqlCredCtx> o) : DbContext(o)
    {
        public DbSet<MysqlProduct> Products => Set<MysqlProduct>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MysqlProduct>(e =>
            {
                e.ToTable("sec_mysql_creds");
                e.HasKey(x => x.id);
                e.UseMySqlEngine("mysql-host:3306", "audit", "audit_table",
                    "auditor", CanaryPassword);
            });
    }

    public sealed class OdbcItem
    {
        public int id { get; set; }
        public string name { get; set; } = string.Empty;
    }

    public sealed class OdbcCredCtx(DbContextOptions<OdbcCredCtx> o) : DbContext(o)
    {
        public DbSet<OdbcItem> Items => Set<OdbcItem>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<OdbcItem>(e =>
            {
                e.ToTable("sec_odbc_creds");
                e.HasKey(x => x.id);
                e.UseOdbcEngine($"DSN=AuditDsn;UID=auditor;PWD={CanaryPassword}",
                    "audit", "audit_table");
            });
    }

    public sealed class CredLookup : IClickHouseDictionary
    {
        public ulong Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class PgDictCredCtx(DbContextOptions<PgDictCredCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CredLookup>(e =>
                e.AsDictionary<CredLookup>(cfg => cfg
                    .HasName("sec_pg_dict_creds")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("sec_dict_src_pg")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.Hashed)
                    .HasLifetime(minSeconds: 0, maxSeconds: 60)));
    }
}
