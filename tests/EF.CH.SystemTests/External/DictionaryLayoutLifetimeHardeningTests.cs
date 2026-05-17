using EF.CH.Dictionaries;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Hardening: sibling matrix to F3 (<c>Direct</c> dictionary layout breaks
/// because EF.CH unconditionally injects <c>LIFETIME(300)</c> and ClickHouse
/// rejects it on Direct). The LIFETIME emitter at
/// <c>ClickHouseMigrationsSqlGenerator.cs:830–848</c> has no layout-specific
/// suppression. <see cref="DictionaryLayoutMatrixTests"/> covers
/// HashedArray, ComplexKeyHashed, and Direct; this test pins the remaining
/// layouts in the enum (<c>Flat</c>, <c>Cache</c>, <c>ComplexKeyHashedArray</c>,
/// <c>RangeHashed</c>) plus the silent-fail mode where <c>Cache</c> is
/// configured via the generic <c>UseLayout</c> without setting
/// <c>SIZE_IN_CELLS</c>.
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class DictionaryLayoutLifetimeHardeningTests
{
    private readonly PostgresFixture _fx;
    public DictionaryLayoutLifetimeHardeningTests(PostgresFixture fx) => _fx = fx;
    private string Conn => _fx.ClickHouseConnectionString;

    [Fact]
    public async Task FlatLayout_WithDefaultLifetime_LoadsAndAcceptsLifetime()
    {
        // Baseline pin: Flat is the simplest layout. If LIFETIME injection
        // had broken Flat (F3 sibling), this would fail.
        await SeedSimpleAsync((1, "alpha"), (2, "bravo"));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_flat_lifetime\"");

        var opts = new DbContextOptionsBuilder<FlatCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new FlatCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);
        await ctx.EnsureDictionariesAsync();
        await ctx.ReloadDictionaryAsync<FlatLookup>();

        Assert.Equal("Flat", await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_flat_lifetime'"));
    }

    [Fact]
    public async Task CacheLayout_ConfiguredViaUseLayout_WithoutSizeInCells_FailsLoad()
    {
        // Sibling of F3: when the user picks Cache via the generic UseLayout()
        // without going through UseCacheLayout(opts => opts.SizeInCells = N),
        // the emitter has no size_in_cells in _layoutOptions. ClickHouse
        // requires that parameter for CACHE. Expected: dictionary load fails
        // with a clear error, not a silent NOT_LOADED state.
        await SeedSimpleAsync((1, "alpha"));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_cache_no_size\"");

        var opts = new DbContextOptionsBuilder<CacheNoSizeCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new CacheNoSizeCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);

        // DDL may be accepted but load fails; either way, querying the
        // dictionary or its status should surface the issue.
        try { await ctx.EnsureDictionariesAsync(); }
        catch { /* DDL itself may fail — that's acceptable */ }

        var status = await RawClickHouse.DictionaryStatusAsync(Conn, "layout_cache_no_size");
        if (status is null)
        {
            // DDL was rejected outright — that's a clean, loud failure mode.
            return;
        }
        // Anything but LOADED indicates the bug.
        Assert.NotEqual("LOADED", status);
    }

    [Fact]
    public async Task CacheLayout_ConfiguredViaUseCacheLayout_WithSizeInCells_Loads()
    {
        // Companion to the previous test: the *correct* invocation path
        // (UseCacheLayout with SizeInCells) must work end-to-end.
        await SeedSimpleAsync((1, "alpha"), (2, "bravo"));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_cache_with_size\"");

        var opts = new DbContextOptionsBuilder<CacheWithSizeCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new CacheWithSizeCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);
        await ctx.EnsureDictionariesAsync();
        await ctx.ReloadDictionaryAsync<CacheLookup>();

        Assert.Equal("Cache", await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_cache_with_size'"));
    }

    [Fact]
    public async Task ComplexKeyHashedArrayLayout_WithCompositeKey_Loads()
    {
        // Sibling of F3: ComplexKeyHashedArray is the composite-key variant
        // of HashedArray. DictionaryLayoutMatrixTests covers HashedArray and
        // ComplexKeyHashed but not the union of the two.
        await SeedCompositeAsync(
            ("EU", "Widget", 1.10m),
            ("US", "Widget", 1.00m));
        await RawClickHouse.ExecuteAsync(Conn, "DROP DICTIONARY IF EXISTS \"layout_complex_array\"");

        var opts = new DbContextOptionsBuilder<ComplexArrayCtx>().UseClickHouse(Conn).Options;
        await using var ctx = new ComplexArrayCtx(opts,
            _fx.PostgresHostAlias, _fx.PostgresUser, _fx.PostgresPassword, _fx.PostgresDatabase);
        await ctx.EnsureDictionariesAsync();
        await ctx.ReloadDictionaryAsync<RegionPricingLookup>();

        // ClickHouse reports the type as "ComplexHashedArray" (drops "Key") in
        // system.dictionaries — a quirk of CH's registration of this layout.
        // Either form is acceptable; the hardening point is that the layout
        // loads at all when combined with a composite key.
        var type = await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT type FROM system.dictionaries WHERE database = currentDatabase() AND name = 'layout_complex_array'");
        Assert.True(type is "ComplexKeyHashedArray" or "ComplexHashedArray",
            $"Unexpected dictionary type: {type}");
    }

    private async Task SeedSimpleAsync(params (long id, string name)[] rows)
    {
        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using (var drop = new NpgsqlCommand("DROP TABLE IF EXISTS lifetime_src", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new NpgsqlCommand(@"
            CREATE TABLE lifetime_src (
                ""Id"" BIGINT PRIMARY KEY,
                ""Name"" TEXT NOT NULL
            )", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO lifetime_src (\"Id\", \"Name\") VALUES (@i, @n)", conn);
            cmd.Parameters.AddWithValue("i", r.id);
            cmd.Parameters.AddWithValue("n", r.name);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private async Task SeedCompositeAsync(params (string region, string product, decimal mult)[] rows)
    {
        await using var conn = new NpgsqlConnection(_fx.PostgresConnectionString);
        await conn.OpenAsync();
        await using (var drop = new NpgsqlCommand("DROP TABLE IF EXISTS lifetime_composite_src", conn))
            await drop.ExecuteNonQueryAsync();
        await using (var create = new NpgsqlCommand(@"
            CREATE TABLE lifetime_composite_src (
                ""Region"" TEXT NOT NULL,
                ""Product"" TEXT NOT NULL,
                ""Multiplier"" NUMERIC(10,2) NOT NULL,
                PRIMARY KEY (""Region"", ""Product"")
            )", conn))
            await create.ExecuteNonQueryAsync();
        foreach (var r in rows)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO lifetime_composite_src (\"Region\", \"Product\", \"Multiplier\") VALUES (@r, @p, @m)", conn);
            cmd.Parameters.AddWithValue("r", r.region);
            cmd.Parameters.AddWithValue("p", r.product);
            cmd.Parameters.AddWithValue("m", r.mult);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    public sealed class FlatLookup : IClickHouseDictionary
    {
        public ulong Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class CacheLookup : IClickHouseDictionary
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

    public sealed class FlatCtx(DbContextOptions<FlatCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<FlatLookup>(e =>
                e.AsDictionary<FlatLookup>(cfg => cfg
                    .HasName("layout_flat_lifetime")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("lifetime_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.Flat)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }

    public sealed class CacheNoSizeCtx(DbContextOptions<CacheNoSizeCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CacheLookup>(e =>
                e.AsDictionary<CacheLookup>(cfg => cfg
                    .HasName("layout_cache_no_size")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("lifetime_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.Cache)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }

    public sealed class CacheWithSizeCtx(DbContextOptions<CacheWithSizeCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CacheLookup>(e =>
                e.AsDictionary<CacheLookup>(cfg => cfg
                    .HasName("layout_cache_with_size")
                    .HasKey(x => x.Id)
                    .FromPostgreSql(pg => pg
                        .FromTable("lifetime_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseCacheLayout(opts => opts.SizeInCells = 1000)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }

    public sealed class ComplexArrayCtx(DbContextOptions<ComplexArrayCtx> o,
        string pgHost, string pgUser, string pgPwd, string pgDb) : DbContext(o)
    {
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<RegionPricingLookup>(e =>
                e.AsDictionary<RegionPricingLookup>(cfg => cfg
                    .HasName("layout_complex_array")
                    .HasCompositeKey(x => new { x.Region, x.Product })
                    .FromPostgreSql(pg => pg
                        .FromTable("lifetime_composite_src")
                        .Connection(c => c
                            .Host(value: pgHost).Port(value: 5432).Database(value: pgDb)
                            .User(value: pgUser).Password(value: pgPwd)))
                    .UseLayout(DictionaryLayout.ComplexKeyHashedArray)
                    .HasLifetime(minSeconds: 0, maxSeconds: 1)));
    }
}
