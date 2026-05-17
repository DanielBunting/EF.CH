using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.External;

/// <summary>
/// Audit-driven extension to <c>TableFunctionTests</c> covering gaps the existing
/// 6 facts don't reach: the <c>s3()</c> table function (no system-tier coverage
/// today), and <c>url()</c> with CSV/TSV format variants plus a malformed-structure
/// error path.
/// </summary>
[Collection(MinioCollection.Name)]
public sealed class TableFunctionS3Tests
{
    private readonly MinioFixture _fx;
    public TableFunctionS3Tests(MinioFixture fx) => _fx = fx;

    [Fact]
    public async Task FromS3_WithCredentials_QueriesJsonEachRow()
    {
        const string key = "data-creds.jsonl";
        await _fx.SeedObjectAsync(key, BuildJsonEachRowPayload());

        await using var ctx = TestContextFactory.Create<S3Ctx>(_fx.ClickHouseConnectionString);

        var rows = await ctx.FromS3<RemoteRow>(
                _fx.InternalObjectUrl(key),
                "JSONEachRow",
                _fx.MinioAccessKey,
                _fx.MinioSecretKey)
            .OrderBy(r => r.id)
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Equal("alpha", rows[0].name);
        Assert.Equal("bravo", rows[1].name);
        Assert.Equal("charlie", rows[2].name);
    }

    [Fact]
    public async Task FromS3_Anonymous_ReadsFromPublicBucket()
    {
        const string key = "data-anon.jsonl";
        await _fx.SeedObjectAsync(key, BuildJsonEachRowPayload());
        await _fx.MakeBucketAnonymousAsync();

        await using var ctx = TestContextFactory.Create<S3Ctx>(_fx.ClickHouseConnectionString);

        var rows = await ctx.FromS3<RemoteRow>(
                _fx.InternalObjectUrl(key),
                "JSONEachRow")
            .ToListAsync();

        Assert.Equal(3, rows.Count);
    }

    [Fact]
    public async Task FromS3_WithExplicitStructure_OverridesInference()
    {
        const string key = "data-structure.jsonl";
        await _fx.SeedObjectAsync(key, BuildJsonEachRowPayload());

        await using var ctx = TestContextFactory.Create<S3Ctx>(_fx.ClickHouseConnectionString);

        var rows = await ctx.FromS3<RemoteRow>(
                _fx.InternalObjectUrl(key),
                "JSONEachRow",
                _fx.MinioAccessKey,
                _fx.MinioSecretKey,
                structure: "id UInt32, name String, score Float64")
            .OrderBy(r => r.id)
            .ToListAsync();

        Assert.Equal(3, rows.Count);
    }

    [Fact]
    public async Task FromS3_BadEndpoint_ThrowsWithoutLeakingSecret()
    {
        const string secret = "supersecretAKIASECRETVALUE";

        await using var ctx = TestContextFactory.Create<S3Ctx>(_fx.ClickHouseConnectionString);

        var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await ctx.FromS3<RemoteRow>(
                    "http://unreachable.invalid:65535/no-bucket/nope.jsonl",
                    "JSONEachRow",
                    "AKIATESTACCESSKEY",
                    secret)
                .ToListAsync();
        });

        Assert.DoesNotContain(secret, ex.ToString(), StringComparison.Ordinal);
    }

    private static string BuildJsonEachRowPayload() =>
        "{\"id\":1,\"name\":\"alpha\",\"score\":10.5}\n" +
        "{\"id\":2,\"name\":\"bravo\",\"score\":20.25}\n" +
        "{\"id\":3,\"name\":\"charlie\",\"score\":30.0}\n";

    public sealed class RemoteRow
    {
        public uint id { get; set; }
        public string name { get; set; } = string.Empty;
        public double score { get; set; }
    }

    public sealed class S3Ctx(DbContextOptions<S3Ctx> o) : DbContext(o)
    {
        public DbSet<RemoteRow> Remote => Set<RemoteRow>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<RemoteRow>(e =>
            {
                e.ToTable("s3_rows");
                e.HasNoKey();
            });
        }
    }
}

/// <summary>
/// Extends the existing JSONEachRow-only <c>FromUrl</c> coverage with CSV and TSV
/// format variants plus a malformed-structure error path.
/// </summary>
[Collection(HttpJsonEachRowCollection.Name)]
public sealed class TableFunctionUrlFormatTests
{
    private readonly HttpJsonEachRowFixture _fx;
    public TableFunctionUrlFormatTests(HttpJsonEachRowFixture fx) => _fx = fx;

    [Fact]
    public async Task FromUrl_Csv_QueriesRows()
    {
        await using var ctx = TestContextFactory.Create<UrlFormatCtx>(_fx.ClickHouseConnectionString);

        var rows = await ctx.FromUrl<RemoteRow>(_fx.InternalCsvUrl, "CSV")
            .OrderBy(r => r.id)
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Equal("alpha", rows[0].name);
        Assert.Equal("charlie", rows[2].name);
    }

    [Fact]
    public async Task FromUrl_Tsv_QueriesRows()
    {
        await using var ctx = TestContextFactory.Create<UrlFormatCtx>(_fx.ClickHouseConnectionString);

        var rows = await ctx.FromUrl<RemoteRow>(_fx.InternalTsvUrl, "TSV")
            .OrderBy(r => r.id)
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.Equal("bravo", rows[1].name);
    }

    [Fact]
    public async Task FromUrl_MalformedStructure_ThrowsServerSideError()
    {
        await using var ctx = TestContextFactory.Create<UrlFormatCtx>(_fx.ClickHouseConnectionString);

        // EF.CH does not validate the structure string client-side — Escape() in
        // ClickHouseTableFunctionExtensions just single-quotes it. The server must
        // reject this.
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await ctx.FromUrl<RemoteRow>(
                    _fx.InternalUrl,
                    "JSONEachRow",
                    structure: "BAD STRUCTURE SYNTAX ###")
                .ToListAsync();
        });
    }

    public sealed class RemoteRow
    {
        public uint id { get; set; }
        public string name { get; set; } = string.Empty;
        public double score { get; set; }
    }

    public sealed class UrlFormatCtx(DbContextOptions<UrlFormatCtx> o) : DbContext(o)
    {
        public DbSet<RemoteRow> Remote => Set<RemoteRow>();

        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<RemoteRow>(e =>
            {
                e.ToTable("url_format_rows");
                e.HasNoKey();
            });
        }
    }
}
