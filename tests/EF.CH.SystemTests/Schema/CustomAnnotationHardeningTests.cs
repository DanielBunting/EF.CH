using EF.CH.Design.Internal;
using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Scaffolding;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin behaviour of an arbitrary user annotation
/// (<c>HasAnnotation("Custom:Key", "value")</c>). The annotation must:
/// <list type="bullet">
///   <item>Stay on the entity type metadata.</item>
///   <item>NOT confuse the DDL generator (custom prefixes shouldn't be emitted
///         as ClickHouse engine clauses).</item>
///   <item>NOT be picked up by the scaffolder on reverse engineer (since CH
///         doesn't store unknown annotations server-side).</item>
/// </list>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CustomAnnotationHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CustomAnnotationHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task CustomAnnotation_StaysOnEntityType_AfterModelBuild()
    {
        await using var ctx = TestContextFactory.Create<CustomCtx>(Conn);
        var entityType = ctx.Model.FindEntityType(typeof(CustomRow))!;

        var ann = entityType.FindAnnotation("Custom:Notes");
        Assert.NotNull(ann);
        Assert.Equal("project-x", ann.Value);

        var prop = entityType.FindProperty(nameof(CustomRow.Name))!;
        var propAnn = prop.FindAnnotation("Custom:Index");
        Assert.NotNull(propAnn);
        Assert.Equal(42, propAnn.Value);
    }

    [Fact]
    public async Task CustomAnnotation_DoesNotBreak_EnsureCreated()
    {
        // Pin that an unknown annotation doesn't crash the DDL generator with
        // "Unsupported annotation" or similar.
        await using var ctx = TestContextFactory.Create<CustomCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "CustomAnnotation_Rows"));
    }

    [Fact]
    public async Task CustomAnnotation_DoesNotAppearInGeneratedDdl()
    {
        await using var ctx = TestContextFactory.Create<CustomCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var ddl = await RawClickHouse.ScalarAsync<string>(Conn,
            "SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'CustomAnnotation_Rows'");

        Assert.DoesNotContain("Custom:Notes", ddl);
        Assert.DoesNotContain("project-x", ddl);
        Assert.DoesNotContain("Custom:Index", ddl);
    }

    [Fact]
    public async Task CustomAnnotation_NotReturnedByScaffolder()
    {
        // Reverse-engineer the DB and verify the scaffolder doesn't invent
        // a "Custom:Notes" annotation out of thin air.
        await using var ctx = TestContextFactory.Create<CustomCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        var services = new ServiceCollection();
        new ClickHouseDesignTimeServices().ConfigureDesignTimeServices(services);
        var factory = services.BuildServiceProvider().GetRequiredService<IDatabaseModelFactory>();
        var model = factory.Create(Conn, new DatabaseModelFactoryOptions());

        var t = model.Tables.Single(x => x.Name == "CustomAnnotation_Rows");
        Assert.Null(t.FindAnnotation("Custom:Notes"));
    }

    public sealed class CustomRow
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class CustomCtx(DbContextOptions<CustomCtx> o) : DbContext(o)
    {
        public DbSet<CustomRow> Rows => Set<CustomRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<CustomRow>(e =>
            {
                e.ToTable("CustomAnnotation_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.HasAnnotation("Custom:Notes", "project-x");
                e.Property(x => x.Name).HasAnnotation("Custom:Index", 42);
            });
    }
}
