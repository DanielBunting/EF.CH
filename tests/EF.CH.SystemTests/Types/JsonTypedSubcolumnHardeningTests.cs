using System.Text;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using Microsoft.EntityFrameworkCore;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin <c>HasTypedJson&lt;T&gt;</c> end-to-end. The fluent method
/// at <c>ClickHousePropertyBuilderExtensions.Json.cs:131</c> sets the
/// <c>JsonTypedMapping</c> annotation and the <c>"JSON"</c> column type. No
/// existing test exercises the runtime path — POCO mapping on the way in,
/// subcolumn projection on the way out — so a regression in either direction
/// would slip through.
///
/// <para>
/// Uses its own ClickHouse container with <c>allow_experimental_json_type=1</c>
/// because the suite-wide <see cref="SingleNodeClickHouseFixture"/> doesn't
/// enable that profile setting.
/// </para>
/// </summary>
public sealed class JsonTypedSubcolumnHardeningTests : IAsyncLifetime
{
    private const string UsersConfig = """
        <clickhouse>
            <profiles>
                <default>
                    <allow_experimental_json_type>1</allow_experimental_json_type>
                </default>
            </profiles>
        </clickhouse>
        """;

    private readonly ClickHouseContainer _container = new ClickHouseBuilder()
        .WithImage(ClusterConfigTemplates.ClickHouseImage)
        .WithResourceMapping(
            Encoding.UTF8.GetBytes(UsersConfig),
            "/etc/clickhouse-server/users.d/json.xml")
        .Build();

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    [Fact]
    public async Task HasTypedJson_OnPocoProperty_CreatesTableWithJsonColumn()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        // The column type must be the native JSON, not String. A regression
        // that fell back to String would still let inserts/reads work for
        // simple cases but lose subcolumn projection support.
        // SqlQuery<T> for a scalar T requires the column to be aliased `Value` —
        // EF Core wraps the user SQL as `SELECT s.Value FROM (...) AS s`.
        var type = await ctx.Database
            .SqlQuery<string>(
                $"""SELECT type AS "Value" FROM system.columns WHERE database = currentDatabase() AND "table" = 'TypedJsonRows' AND name = 'Metadata'""")
            .SingleAsync();
        Assert.Equal("JSON", type);
    }

    [Fact]
    public async Task HasTypedJson_RoundTripsPoco()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        var inserted = new TypedJsonRow
        {
            Id = 1,
            Metadata = new OrderMetadata
            {
                CustomerName = "Alice",
                ShippingAddress = "1 Long Street",
                Priority = 5,
            },
        };
        ctx.Rows.Add(inserted);
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var fetched = await ctx.Rows.SingleAsync();
        Assert.Equal(1u, fetched.Id);
        Assert.Equal("Alice", fetched.Metadata.CustomerName);
        Assert.Equal("1 Long Street", fetched.Metadata.ShippingAddress);
        Assert.Equal(5, fetched.Metadata.Priority);
    }

    [Fact]
    public async Task HasTypedJson_SubcolumnProjection_TranslatesToDotPath()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.AddRange(
            new TypedJsonRow { Id = 1, Metadata = new() { CustomerName = "Alice", Priority = 1 } },
            new TypedJsonRow { Id = 2, Metadata = new() { CustomerName = "Bob", Priority = 2 } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        // Subcolumn projection: SELECT only the CustomerName subfield. SQL must
        // contain the dot-pathed identifier — a regression that drops the
        // subcolumn syntax would emit the full JSON blob and parse it
        // client-side instead.
        var sql = ctx.Rows.OrderBy(r => r.Id).Select(r => r.Metadata.CustomerName).ToQueryString();
        Assert.Contains("Metadata", sql);
        Assert.Contains("CustomerName", sql);

        var names = await ctx.Rows.OrderBy(r => r.Id).Select(r => r.Metadata.CustomerName).ToListAsync();
        Assert.Equal(new[] { "Alice", "Bob" }, names);
    }

    [Fact]
    public async Task HasTypedJson_WhereOnSubcolumn_FiltersServerSide()
    {
        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        ctx.Rows.AddRange(
            new TypedJsonRow { Id = 1, Metadata = new() { CustomerName = "Alice", Priority = 1 } },
            new TypedJsonRow { Id = 2, Metadata = new() { CustomerName = "Bob", Priority = 9 } },
            new TypedJsonRow { Id = 3, Metadata = new() { CustomerName = "Charlie", Priority = 5 } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var hi = await ctx.Rows
            .Where(r => r.Metadata.Priority > 3)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 3 }, hi);
    }

    private TypedJsonCtx Create()
    {
        var options = new DbContextOptionsBuilder<TypedJsonCtx>()
            .UseClickHouse(_container.GetConnectionString())
            .Options;
        return new TypedJsonCtx(options);
    }

    public sealed class OrderMetadata
    {
        public string CustomerName { get; set; } = string.Empty;
        public string ShippingAddress { get; set; } = string.Empty;
        public int Priority { get; set; }
    }

    public sealed class TypedJsonRow
    {
        public uint Id { get; set; }
        public OrderMetadata Metadata { get; set; } = new();
    }

    public sealed class TypedJsonCtx(DbContextOptions<TypedJsonCtx> o) : DbContext(o)
    {
        public DbSet<TypedJsonRow> Rows => Set<TypedJsonRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TypedJsonRow>(e =>
            {
                e.ToTable("TypedJsonRows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Metadata).HasTypedJson<OrderMetadata>();
            });
    }
}
