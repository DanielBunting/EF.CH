using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Minio;
using Minio.DataModel.Args;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.SystemTests.Fixtures;

/// <summary>
/// Co-located MinIO + ClickHouse pair on a private Docker network so ClickHouse's
/// <c>s3()</c> table function can reach the MinIO endpoint via container alias.
/// MinIO speaks the S3 API, so it's a fixture-local stand-in for AWS S3.
///
/// The fixture seeds a single bucket (<see cref="BucketName"/>) and exposes helpers
/// to upload additional objects. Anonymous read access can be enabled per-bucket
/// for tests that exercise the credential-less <c>s3()</c> form.
/// </summary>
public sealed class MinioFixture : IAsyncLifetime
{
    private readonly string _token = Guid.NewGuid().ToString("N")[..8];
    private INetwork? _network;
    private IContainer? _minio;
    private ClickHouseContainer? _clickhouse;

    public string MinioHostAlias { get; private set; } = "";
    public int MinioInternalPort => 9000;
    public string MinioAccessKey => "minioadmin";
    public string MinioSecretKey => "minioadmin";
    public string BucketName => "efch-test";

    /// <summary>Endpoint ClickHouse uses to reach MinIO (container alias).</summary>
    public string InternalEndpoint => $"http://{MinioHostAlias}:{MinioInternalPort}";

    /// <summary>Endpoint the test process uses (mapped host port).</summary>
    public string ExternalEndpoint =>
        $"http://localhost:{_minio!.GetMappedPublicPort(MinioInternalPort)}";

    public string ClickHouseConnectionString => _clickhouse!.GetConnectionString();

    public async Task InitializeAsync()
    {
        _network = new NetworkBuilder().WithName($"efch-minio-{_token}").Build();
        await _network.CreateAsync();

        MinioHostAlias = $"minio-{_token}";

        _minio = new ContainerBuilder()
            .WithImage("minio/minio:latest")
            .WithNetwork(_network)
            .WithNetworkAliases(MinioHostAlias)
            .WithHostname(MinioHostAlias)
            .WithEnvironment("MINIO_ROOT_USER", MinioAccessKey)
            .WithEnvironment("MINIO_ROOT_PASSWORD", MinioSecretKey)
            .WithCommand("server", "/data")
            .WithPortBinding(MinioInternalPort, true)
            .WithWaitStrategy(Wait.ForUnixContainer()
                .UntilHttpRequestIsSucceeded(r => r
                    .ForPort((ushort)MinioInternalPort)
                    .ForPath("/minio/health/ready")))
            .Build();

        _clickhouse = new ClickHouseBuilder()
            .WithImage(ClusterConfigTemplates.ClickHouseImage)
            .WithNetwork(_network)
            .Build();

        await Task.WhenAll(_minio.StartAsync(), _clickhouse.StartAsync());

        await EnsureBucketAsync(BucketName);
    }

    /// <summary>
    /// Uploads <paramref name="content"/> as an object at <paramref name="objectKey"/>
    /// under <see cref="BucketName"/>. Returns the s3:// URL ClickHouse should use.
    /// </summary>
    public async Task SeedObjectAsync(string objectKey, string content)
    {
        var bytes = Encoding.UTF8.GetBytes(content);
        await using var stream = new MemoryStream(bytes);

        var client = CreateClient();
        var put = new PutObjectArgs()
            .WithBucket(BucketName)
            .WithObject(objectKey)
            .WithStreamData(stream)
            .WithObjectSize(bytes.LongLength);
        await client.PutObjectAsync(put);
    }

    /// <summary>
    /// Switches <paramref name="bucket"/> (default <see cref="BucketName"/>) to allow
    /// anonymous reads. Required for tests of <c>s3()</c>'s credential-less overload.
    /// </summary>
    public async Task MakeBucketAnonymousAsync(string? bucket = null)
    {
        bucket ??= BucketName;
        // Standard public-read bucket policy in S3 JSON form.
        var policy = $@"{{
  ""Version"": ""2012-10-17"",
  ""Statement"": [
    {{
      ""Effect"": ""Allow"",
      ""Principal"": {{ ""AWS"": [""*""] }},
      ""Action"": [""s3:GetObject""],
      ""Resource"": [""arn:aws:s3:::{bucket}/*""]
    }}
  ]
}}";
        var client = CreateClient();
        var args = new SetPolicyArgs().WithBucket(bucket).WithPolicy(policy);
        await client.SetPolicyAsync(args);
    }

    /// <summary>The URL ClickHouse should pass to <c>s3()</c> for the given object.</summary>
    public string InternalObjectUrl(string objectKey, string? bucket = null)
        => $"{InternalEndpoint}/{bucket ?? BucketName}/{objectKey}";

    private IMinioClient CreateClient() => new MinioClient()
        .WithEndpoint(ExternalEndpoint.Replace("http://", "").Replace("https://", ""))
        .WithCredentials(MinioAccessKey, MinioSecretKey)
        .Build();

    private async Task EnsureBucketAsync(string bucket)
    {
        var client = CreateClient();
        var exists = await client.BucketExistsAsync(new BucketExistsArgs().WithBucket(bucket));
        if (!exists)
            await client.MakeBucketAsync(new MakeBucketArgs().WithBucket(bucket));
    }

    public async Task DisposeAsync()
    {
        if (_clickhouse is not null) try { await _clickhouse.DisposeAsync(); } catch { }
        if (_minio is not null) try { await _minio.DisposeAsync(); } catch { }
        if (_network is not null) try { await _network.DeleteAsync(); } catch { }
    }
}
