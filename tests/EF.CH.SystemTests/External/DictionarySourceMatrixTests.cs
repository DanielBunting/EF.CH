using System.Text;
using EF.CH.Dictionaries;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Live coverage for dictionary sources beyond PostgreSQL. The existing
/// <see cref="PostgresDictionaryTests"/> exercises the PostgreSQL source end-to-end;
/// MySQL and HTTP sources have <i>unit-tier</i> tests in
/// <c>ExternalDictionaryTests.cs</c> but no system-tier coverage, so a regression
/// in <c>DictionaryConfigResolver</c>'s MySQL or HTTP rendering would slip
/// through without a real connection to verify.
///
/// <para>
/// Out of scope: Redis, ODBC, MongoDB, File, Executable, and ClickHouse self-reference.
/// <see cref="ExternalDictionaryConfiguration{TDictionary}"/> exposes only
/// <c>FromPostgreSql</c>, <c>FromMySql</c>, and <c>FromHttp</c> — the other
/// sources the audit lists are feature gaps in the EF.CH fluent surface and
/// cannot be exercised without first implementing the builder.
/// </para>
/// </summary>
public sealed class DictionarySourceMatrixTests
{
    [Collection(MySqlCollection.Name)]
    public sealed class MySqlSourceTests
    {
        private readonly MySqlFixture _fx;
        public MySqlSourceTests(MySqlFixture fx) => _fx = fx;
        private string Conn => _fx.ClickHouseConnectionString;

        [Fact]
        public async Task MySqlSource_ReloadsAndQueries()
        {
            await SeedMySqlAsync(
                (1L, "alpha"),
                (2L, "bravo"),
                (3L, "charlie"));
            await RawClickHouse.ExecuteAsync(Conn,
                "DROP DICTIONARY IF EXISTS \"src_matrix_mysql\"");

            var opts = new DbContextOptionsBuilder<Ctx>().UseClickHouse(Conn).Options;
            await using var ctx = new Ctx(opts,
                _fx.MySqlHostAlias, _fx.MySqlUser, _fx.MySqlPassword, _fx.MySqlDatabase);
            await ctx.EnsureDictionariesAsync();
            await ctx.ReloadDictionaryAsync<MySqlSourceLookup>();

            // Confirm CH sees it as a MySQL-sourced dictionary via system.dictionaries.
            var src = await RawClickHouse.ScalarAsync<string>(Conn,
                "SELECT source FROM system.dictionaries WHERE database = currentDatabase() AND name = 'src_matrix_mysql'");
            Assert.Contains("MySQL", src);

            var dict = new ClickHouseDictionary<MySqlSourceLookup, ulong>(ctx);
            Assert.Equal("alpha", await dict.GetAsync(1uL, x => x.Name));
            Assert.Equal("charlie", await dict.GetAsync(3uL, x => x.Name));
        }

        private async Task SeedMySqlAsync(params (long id, string name)[] rows)
        {
            await using var conn = new MySqlConnection(_fx.MySqlConnectionString);
            await conn.OpenAsync();
            await using (var drop = new MySqlCommand("DROP TABLE IF EXISTS dict_src_mysql", conn))
                await drop.ExecuteNonQueryAsync();
            await using (var create = new MySqlCommand(@"
                CREATE TABLE dict_src_mysql (
                    Id BIGINT PRIMARY KEY,
                    Name VARCHAR(255) NOT NULL
                )", conn))
                await create.ExecuteNonQueryAsync();
            foreach (var r in rows)
            {
                await using var cmd = new MySqlCommand(
                    "INSERT INTO dict_src_mysql (Id, Name) VALUES (@i, @n)", conn);
                cmd.Parameters.AddWithValue("@i", r.id);
                cmd.Parameters.AddWithValue("@n", r.name);
                await cmd.ExecuteNonQueryAsync();
            }
        }

        public sealed class MySqlSourceLookup : IClickHouseDictionary
        {
            public ulong Id { get; set; }
            public string Name { get; set; } = string.Empty;
        }

        public sealed class Ctx(DbContextOptions<Ctx> o,
            string mysqlHost, string mysqlUser, string mysqlPwd, string mysqlDb) : DbContext(o)
        {
            protected override void OnModelCreating(ModelBuilder mb) =>
                mb.Entity<MySqlSourceLookup>(e =>
                    e.AsDictionary<MySqlSourceLookup>(cfg => cfg
                        .HasName("src_matrix_mysql")
                        .HasKey(x => x.Id)
                        .FromMySql(my => my
                            .FromTable("dict_src_mysql")
                            .Connection(c => c
                                .Host(value: mysqlHost).Port(value: 3306).Database(value: mysqlDb)
                                .User(value: mysqlUser).Password(value: mysqlPwd)))
                        .UseLayout(DictionaryLayout.Hashed)
                        .HasLifetime(minSeconds: 0, maxSeconds: 1)));
        }
    }

    [Collection(HttpJsonEachRowCollection.Name)]
    public sealed class HttpSourceTests
    {
        private readonly HttpJsonEachRowFixture _fx;
        public HttpSourceTests(HttpJsonEachRowFixture fx) => _fx = fx;
        private string Conn => _fx.ClickHouseConnectionString;

        [Fact]
        public async Task HttpSource_JsonEachRow_ReloadsAndQueries()
        {
            await RawClickHouse.ExecuteAsync(Conn,
                "DROP DICTIONARY IF EXISTS \"src_matrix_http\"");

            // The HttpJsonEachRowFixture serves a fixed payload at InternalUrl
            // with id/name/score columns. Map id→Id (UInt32) and name→Name on
            // the dictionary so the dictGet lookup returns the expected string.
            var opts = new DbContextOptionsBuilder<Ctx>().UseClickHouse(Conn).Options;
            await using var ctx = new Ctx(opts, _fx.InternalUrl);
            await ctx.EnsureDictionariesAsync();
            await ctx.ReloadDictionaryAsync<HttpSourceLookup>();

            var src = await RawClickHouse.ScalarAsync<string>(Conn,
                "SELECT source FROM system.dictionaries WHERE database = currentDatabase() AND name = 'src_matrix_http'");
            Assert.Contains("HTTP", src, StringComparison.OrdinalIgnoreCase);

            var dict = new ClickHouseDictionary<HttpSourceLookup, uint>(ctx);
            Assert.Equal("alpha", await dict.GetAsync(1u, x => x.name));
            Assert.Equal("bravo", await dict.GetAsync(2u, x => x.name));
            Assert.Equal("charlie", await dict.GetAsync(3u, x => x.name));
        }

        public sealed class HttpSourceLookup : IClickHouseDictionary
        {
            // Names lower-case to match the JSON keys in the fixture's payload.
            public uint id { get; set; }
            public string name { get; set; } = string.Empty;
        }

        public sealed class Ctx(DbContextOptions<Ctx> o, string url) : DbContext(o)
        {
            protected override void OnModelCreating(ModelBuilder mb) =>
                mb.Entity<HttpSourceLookup>(e =>
                    e.AsDictionary<HttpSourceLookup>(cfg => cfg
                        .HasName("src_matrix_http")
                        .HasKey(x => x.id)
                        .FromHttp(http => http
                            .Url(value: url)
                            .Format("JSONEachRow"))
                        .UseLayout(DictionaryLayout.Hashed)
                        .HasLifetime(minSeconds: 0, maxSeconds: 1)));
        }
    }
}
