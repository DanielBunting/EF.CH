using EF.CH.Design.Internal;
using EF.CH.Extensions;
using EF.CH.Metadata;
using EF.CH.Metadata.Internal;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.Tests.Migrations;

/// <summary>
/// Extends <see cref="AnnotationCodeGeneratorRoundTripTests"/> by pinning the *current*
/// scaffolder behaviour for annotations and engines that the code generator does NOT
/// have typed fluent emission for: Distributed, KeeperMap, external engines
/// (PostgreSQL/MySQL/Redis/ODBC), JSON options, LowCardinality, column-level
/// AggregateFunction. Each fact asserts what the generator does today so any future
/// change to the gap (either filling it in or regressing) trips the test.
///
/// Also pins the engines/annotations that *are* already wired through but aren't
/// covered by the original file: HasSampleBy, UseBloomFilter, UseTokenBF, UseNgramBF.
/// </summary>
public class AnnotationCodeGeneratorRoundTripExtendedTests
{
    #region Entity-level — current gap (Distributed silently drops, others throw)

    [Fact]
    public void Distributed_ShardingKey_FallsThroughAsRawAnnotation()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseDistributed("test_cluster", "default", "events_local")
                .WithShardingKey(e => e.UserId)
                .WithPolicy("ssd_policy");
        });

        Assert.Equal("UserId", entityType[ClickHouseAnnotationNames.DistributedShardingKey]);
        Assert.Equal("ssd_policy", entityType[ClickHouseAnnotationNames.DistributedPolicyName]);
        Assert.Equal("test_cluster", entityType[ClickHouseAnnotationNames.DistributedCluster]);
        Assert.Equal(ClickHouseEngineNames.Distributed, entityType[ClickHouseAnnotationNames.Engine]);

        var calls = GenerateEntityCalls(entityType, generator);

        // Distributed is in SupportedEngines but has no switch case in the generator,
        // so no typed UseDistributed/WithShardingKey/WithPolicy fragments are emitted.
        Assert.DoesNotContain(calls, c => c.Method == "UseDistributed");
        Assert.DoesNotContain(calls, c => c.Method == "WithShardingKey");
        Assert.DoesNotContain(calls, c => c.Method == "WithPolicy");
    }

    [Fact]
    public void KeeperMap_RootPath_ThrowsNotSupportedExceptionFromGenerator()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseKeeperMapEngine("/clickhouse/kv/users", nameof(TestEntity.Id), keysLimit: 1000UL);
        });

        Assert.Equal("/clickhouse/kv/users", entityType[ClickHouseAnnotationNames.KeeperMapRootPath]);
        Assert.Equal(1000UL, entityType[ClickHouseAnnotationNames.KeeperMapKeysLimit]);

        // KeeperMap is NOT in ClickHouseAnnotationCodeGenerator.SupportedEngines,
        // so the generator throws when asked to emit fluent calls.
        Assert.Throws<NotSupportedException>(() => GenerateEntityCalls(entityType, generator));
    }

    [Theory]
    [InlineData("PostgreSql")]
    [InlineData("MySql")]
    [InlineData("Redis")]
    [InlineData("Odbc")]
    public void ExternalEngine_ArgsFallThrough_AndGeneratorThrows(string engineKind)
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            switch (engineKind)
            {
                case "PostgreSql":
                    b.UsePostgreSqlEngine("pg:5432", "db", "tbl", "user", "pass");
                    break;
                case "MySql":
                    b.UseMySqlEngine("mysql:3306", "db", "tbl", "user", "pass");
                    break;
                case "Redis":
                    b.UseRedisEngine("redis:6379", dbIndex: 0);
                    break;
                case "Odbc":
                    b.UseOdbcEngine("DSN=test", "db", "tbl");
                    break;
            }
        });

        Assert.NotNull(entityType.FindAnnotation(ClickHouseAnnotationNames.ExternalEngineArguments));

        // External engines aren't in SupportedEngines either, so the generator throws.
        Assert.Throws<NotSupportedException>(() => GenerateEntityCalls(entityType, generator));
    }

    #endregion

    #region Entity-level — passing pins for wired methods not covered by the original file

    [Fact]
    public void SampleBy_RoundTripsAsHasSampleByCall()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.HasSampleBy("UserId");
        });

        var calls = GenerateEntityCalls(entityType, generator);

        var sampleByCall = Assert.Single(calls, c => c.Method == "HasSampleBy");
        var arg = Assert.Single(sampleByCall.Arguments);
        Assert.Equal("UserId", arg);
    }

    #endregion

    #region Property-level — current gap

    [Fact]
    public void JsonOptions_FallThroughAsRawAnnotation()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.Property(e => e.Metadata)
                .HasColumnType("JSON")
                .HasJsonOptions(maxDynamicPaths: 1024, maxDynamicTypes: 32);
        });

        var property = entityType.FindProperty(nameof(TestEntity.Metadata))!;
        Assert.Equal(1024, property[ClickHouseAnnotationNames.JsonMaxDynamicPaths]);
        Assert.Equal(32, property[ClickHouseAnnotationNames.JsonMaxDynamicTypes]);

        var calls = GeneratePropertyCalls(property, generator);

        // The property-level generator only handles CompressionCodec; JSON option
        // annotations are not emitted as typed HasJsonOptions/HasMaxDynamicPaths calls.
        Assert.DoesNotContain(calls, c => c.Method == "HasJsonOptions");
        Assert.DoesNotContain(calls, c => c.Method == "HasMaxDynamicPaths");
        Assert.DoesNotContain(calls, c => c.Method == "HasMaxDynamicTypes");
    }

    [Fact]
    public void LowCardinality_Column_PinnedViaColumnTypeOnly()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.Property(e => e.Status).HasLowCardinality();
        });

        var property = entityType.FindProperty(nameof(TestEntity.Status))!;

        // HasLowCardinality sets ColumnType only — no ClickHouse-prefixed annotation,
        // and consequently no typed fluent call is emitted by the generator.
        Assert.Equal("LowCardinality(Nullable(String))", property.GetColumnType());

        var calls = GeneratePropertyCalls(property, generator);
        Assert.DoesNotContain(calls, c => c.Method == "HasLowCardinality");
    }

    [Fact]
    public void AggregateFunction_Column_FallsThroughAsRawAnnotation()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.Property(e => e.CountState).HasAggregateFunction("count", typeof(ulong));
        });

        var property = entityType.FindProperty(nameof(TestEntity.CountState))!;
        Assert.Equal("count", property[ClickHouseAnnotationNames.AggregateFunctionName]);
        Assert.NotNull(property[ClickHouseAnnotationNames.AggregateFunctionType]);

        var calls = GeneratePropertyCalls(property, generator);
        Assert.DoesNotContain(calls, c => c.Method == "HasAggregateFunction");
    }

    #endregion

    #region Index-level — passing pins for skip index parameter round-trip

    [Fact]
    public void SkipIndex_BloomFilter_RoundTripsAsUseBloomFilterCall()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.HasIndex(e => e.Email)
                .HasDatabaseName("idx_email")
                .UseBloomFilter(0.025)
                .HasGranularity(2);
        });

        var index = Assert.Single(entityType.GetIndexes());
        var calls = GenerateIndexCalls(index, generator);

        var bloomCall = Assert.Single(calls, c => c.Method == "UseBloomFilter");
        Assert.Equal(0.025, Assert.Single(bloomCall.Arguments));

        var granCall = Assert.Single(calls, c => c.Method == "HasGranularity");
        Assert.Equal(2, Assert.Single(granCall.Arguments));
    }

    [Fact]
    public void SkipIndex_TokenBF_RoundTripsAsUseTokenBFCall()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.HasIndex(e => e.Email)
                .HasDatabaseName("idx_email_tok")
                .UseTokenBF(size: 10240, hashes: 3, seed: 0)
                .HasGranularity(4);
        });

        var index = Assert.Single(entityType.GetIndexes());
        var calls = GenerateIndexCalls(index, generator);

        var tokenCall = Assert.Single(calls, c => c.Method == "UseTokenBF");
        Assert.Equal(3, tokenCall.Arguments.Count);
        Assert.Equal(10240, tokenCall.Arguments[0]);
        Assert.Equal(3, tokenCall.Arguments[1]);
        Assert.Equal(0, tokenCall.Arguments[2]);
    }

    [Fact]
    public void SkipIndex_NgramBF_RoundTripsAsUseNgramBFCall()
    {
        var (entityType, generator) = Setup(b =>
        {
            b.HasKey(e => e.Id);
            b.UseMergeTree(nameof(TestEntity.Id));
            b.HasIndex(e => e.Email)
                .HasDatabaseName("idx_email_ng")
                .UseNgramBF(ngramSize: 4, size: 10240, hashes: 3, seed: 0)
                .HasGranularity(5);
        });

        var index = Assert.Single(entityType.GetIndexes());
        var calls = GenerateIndexCalls(index, generator);

        var ngramCall = Assert.Single(calls, c => c.Method == "UseNgramBF");
        Assert.Equal(4, ngramCall.Arguments.Count);
        Assert.Equal(4, ngramCall.Arguments[0]);
        Assert.Equal(10240, ngramCall.Arguments[1]);
        Assert.Equal(3, ngramCall.Arguments[2]);
        Assert.Equal(0, ngramCall.Arguments[3]);
    }

    #endregion

    #region Helpers (mirror AnnotationCodeGeneratorRoundTripTests.cs)

    private static (IEntityType EntityType, IAnnotationCodeGenerator Generator) Setup(
        Action<EntityTypeBuilder<TestEntity>> configure)
    {
        var ctx = new TestDbContext(configure);
        var entityType = ctx.Model.FindEntityType(typeof(TestEntity))!;

        var services = new ServiceCollection();
        new ClickHouseDesignTimeServices().ConfigureDesignTimeServices(services);
        var generator = services.BuildServiceProvider().GetRequiredService<IAnnotationCodeGenerator>();

        return (entityType, generator);
    }

    private static IReadOnlyList<MethodCallCodeFragment> GenerateEntityCalls(
        IEntityType entityType, IAnnotationCodeGenerator generator)
    {
        var annotations = entityType.GetAnnotations().ToDictionary(a => a.Name, a => (IAnnotation)a);
        return generator.GenerateFluentApiCalls(entityType, annotations);
    }

    private static IReadOnlyList<MethodCallCodeFragment> GeneratePropertyCalls(
        IProperty property, IAnnotationCodeGenerator generator)
    {
        var annotations = property.GetAnnotations().ToDictionary(a => a.Name, a => (IAnnotation)a);
        return generator.GenerateFluentApiCalls(property, annotations);
    }

    private static IReadOnlyList<MethodCallCodeFragment> GenerateIndexCalls(
        IIndex index, IAnnotationCodeGenerator generator)
    {
        var annotations = index.GetAnnotations().ToDictionary(a => a.Name, a => (IAnnotation)a);
        return generator.GenerateFluentApiCalls(index, annotations);
    }

    private sealed class TestEntity
    {
        public int Id { get; set; }
        public int UserId { get; set; }
        public string? Status { get; set; }
        public string Email { get; set; } = string.Empty;
        public byte[] CountState { get; set; } = Array.Empty<byte>();
        public string Metadata { get; set; } = "{}";
    }

    private sealed class TestDbContext : DbContext
    {
        private readonly Action<EntityTypeBuilder<TestEntity>> _configure;
        public TestDbContext(Action<EntityTypeBuilder<TestEntity>> configure)
            => _configure = configure;
        protected override void OnConfiguring(DbContextOptionsBuilder options)
            => options
                .UseClickHouse("Host=localhost;Database=test")
                .EnableServiceProviderCaching(false);
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => _configure(modelBuilder.Entity<TestEntity>());
    }

    #endregion
}
