using EF.CH.Dictionaries;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Live coverage for the dictionary layouts that <see cref="DictionaryLayoutTests"/>
/// doesn't reach: <c>HashedArray</c>, <c>ComplexKeyHashed</c> (composite key), and
/// <c>Direct</c>. The unit-tier <c>DictionaryTests</c> enumerates the
/// <see cref="DictionaryLayout"/> enum but only exercises <c>Hashed</c> end-to-end
/// against a live ClickHouse + source; without these tests, a regression in the
/// <c>DictionaryConfigResolver.GetLayoutSql</c> branch for the other variants
/// would not be caught.
///
/// Out of scope here: <c>IpTrie</c> and <c>Polygon</c> — the
/// <see cref="DictionaryLayout"/> enum does not expose them yet, so there is
/// no public surface to test. <c>RangeHashed</c> needs a range column pair on
/// the source schema and is not yet wired through the fluent API; skipped for
/// the same reason.
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class DictionaryLayoutMatrixTests
{
    private readonly PostgresFixture _fx;
    public DictionaryLayoutMatrixTests(PostgresFixture fx) => _fx = fx;
    private string Conn => _fx.ClickHouseConnectionString;

    [Fact]
    public async Task HashedArrayLayout_RendersAndQueries()
    {
        await SeedSimpleAsync((1, "alpha"), (2, "bravo"));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_hashed_array\"");

        var opts = new DbContextOptionsBuilder<HashedArrayCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new HashedArrayCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);
        await ctx.EnsureDictionariesAsync();
        await ctx.ReloadDictionaryAsync<HashedArrayLookup>();

        Assert.Equal("HashedArray", await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_hashed_array'"));

        var dict = new ClickHouseDictionary<HashedArrayLookup, ulong>(ctx);
        Assert.Equal("alpha", await dict.GetAsync(1uL, x => x.Name));
        Assert.Equal("bravo", await dict.GetAsync(2uL, x => x.Name));
    }

    [Fact]
    public async Task DirectLayout_RendersAndQueries()
    {
        await SeedSimpleAsync((1, "one"), (2, "two"));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_direct\"");

        var opts = new DbContextOptionsBuilder<DirectCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new DirectCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);

        await ctx.EnsureDictionariesAsync();

        // Direct layout has no in-memory cache and is not preloaded — `system.dictionaries`
        // reports `type=''` and `status=NOT_LOADED` until the first lookup forces a load.
        // Query the dictionary first so the subsequent metadata assertion sees `type=Direct`.
        var dict = new ClickHouseDictionary<DirectLookup, ulong>(ctx);
        Assert.Equal("one", await dict.GetAsync(1uL, x => x.Name));

        Assert.Equal("Direct", await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_direct'"));
    }

    [Fact]
    public async Task ComplexKeyHashedLayout_RendersAndQueriesByCompositeKey()
    {
        await SeedCompositeAsync(
            ("EU", "Widget", 1.10m),
            ("US", "Widget", 1.00m),
            ("EU", "Gadget", 1.25m));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_complex_hashed\"");

        var opts = new DbContextOptionsBuilder<ComplexCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new ComplexCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);
        await ctx.EnsureDictionariesAsync();
        await ctx.ReloadDictionaryAsync<RegionPricingLookup>();

        Assert.Equal("ComplexKeyHashed", await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_complex_hashed'"));

        // Probe the dictionary via raw SQL — the typed <see cref="ClickHouseDictionary{T,TKey}"/>
        // helper isn't designed for composite keys.
        var eu = await RawClickHouse.ScalarAsync<decimal>(Conn,
            "SELECT dictGet('layout_complex_hashed', 'Multiplier', ('EU', 'Widget'))");
        Assert.Equal(1.10m, eu);

        var us = await RawClickHouse.ScalarAsync<decimal>(Conn,
            "SELECT dictGet('layout_complex_hashed', 'Multiplier', ('US', 'Widget'))");
        Assert.Equal(1.00m, us);
    }

    private async Task SeedSimpleAsync(params (long id, string name)[] rows)
    {
        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using (var drop = new NpgsqlCommand("DROP TABLE IF EXISTS layout_matrix_src", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new NpgsqlCommand(@"
            CREATE TABLE layout_matrix_src (
                ""Id"" BIGINT PRIMARY KEY,
                ""Name"" TEXT NOT NULL
            )", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO layout_matrix_src (\"Id\", \"Name\") VALUES (@i, @n)", conn);
            cmd.Parameters.AddWithValue("i", r.id);
            cmd.Parameters.AddWithValue("n", r.name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private async Task SeedCompositeAsync(params (string region, string product, decimal mult)[] rows)
    {
        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using (var drop = new NpgsqlCommand("DROP TABLE IF EXISTS layout_composite_src", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new NpgsqlCommand(@"
            CREATE TABLE layout_composite_src (
                ""Region"" TEXT NOT NULL,
                ""Product"" TEXT NOT NULL,
                ""Multiplier"" NUMERIC(10,2) NOT NULL,
                PRIMARY KEY (""Region"", ""Product"")
            )", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO layout_composite_src (\"Region\", \"Product\", \"Multiplier\") VALUES (@r, @p, @m)", conn);
            cmd.Parameters.AddWithValue("r", r.region);
            cmd.Parameters.AddWithValue("p", r.product);
            cmd.Parameters.AddWithValue("m", r.mult);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    public sealed class HashedArrayLookup : IClickHouseDictionary
    {
        public ulong Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class DirectLookup : IClickHouseDictionary
    {
        public ulong Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class RegionPricingLookup : IClickHouseDictionary
    {
        public string Region { get; set; } = string.Empty;
        public string Product { get; set; } = string.Empty;
        public decimal Multiplier { get; set; }
    }

    public sealed class HashedArrayCtx(DbContextOptions<HashedArrayCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<HashedArrayLookup>(e =>
                e.AsDictionary<HashedArrayLookup>(cfg => cfg
                    .HasName("layout_hashed_array")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("layout_matrix_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.HashedArray)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }

    public sealed class DirectCtx(DbContextOptions<DirectCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DirectLookup>(e =>
                e.AsDictionary<DirectLookup>(cfg => cfg
                    .HasName("layout_direct")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("layout_matrix_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.Direct)));
        // Direct has no LIFETIME — it queries on demand. ClickHouse rejects
        // LIFETIME on direct dictionaries, so we omit it.
    }

    public sealed class ComplexCtx(DbContextOptions<ComplexCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RegionPricingLookup>(e =>
                e.AsDictionary<RegionPricingLookup>(cfg => cfg
                    .HasName("layout_complex_hashed")
                    .HasCompositeKey(x => new { x.Region, x.Product })
                    .FromPostgreSql(pg => pg
                        .FromTable("layout_composite_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.ComplexKeyHashed)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }
}
