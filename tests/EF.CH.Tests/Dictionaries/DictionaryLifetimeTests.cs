using EF.CH.Dictionaries;
using EF.CH.Extensions;
using EF.CH.Metadata;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EF.CH.Tests.Dictionaries;

/// <summary>
/// Pins the LIFETIME clause emitted by the dictionary DDL generator. The existing
/// <see cref="EF.CH.Tests.Features.DictionaryDdlTests"/> only covers
/// <c>LIFETIME(0)</c> and <c>LIFETIME(MIN n MAX m)</c>; this file extends to
/// pin the single-value form (min=0, max&gt;0 → <c>LIFETIME(n)</c>), the
/// default-omitted shape (no min/max annotation), and the no-validation pass-through
/// of negative values.
/// </summary>
public class DictionaryLifetimeTests
{
    [Fact]
    public void Lifetime_MinZero_MaxNonZero_RendersAsSingleValueClause()
    {
        var sql = GenerateDictionarySql(op =>
        {
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMin, 0);
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMax, 300);
        });

        Assert.Contains("LIFETIME(300)", sql);
        Assert.DoesNotContain("LIFETIME(MIN", sql);
    }

    [Fact]
    public void Lifetime_MinPositive_MaxPositive_RendersAsMinMaxClause()
    {
        // Duplicates a slice of the existing covered case to anchor the contrast
        // with the min=0 collapse above.
        var sql = GenerateDictionarySql(op =>
        {
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMin, 30);
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMax, 90);
        });

        Assert.Contains("LIFETIME(MIN 30 MAX 90)", sql);
    }

    [Fact]
    public void Lifetime_NoAnnotations_FallsBackToBuiltInDefault()
    {
        // Pin: when neither LifetimeMin nor LifetimeMax is set, the generator
        // injects a default LIFETIME of 300 seconds rather than omitting the
        // clause or emitting LIFETIME(0). A user who *intends* to disable
        // auto-refresh must explicitly call HasNoAutoRefresh() (or set
        // LifetimeMax=0) — the absence of any call does not equal "no refresh".
        var sql = GenerateDictionarySql(op => { });

        Assert.Contains("LIFETIME(300)", sql);
    }

    [Fact]
    public void Lifetime_NegativeValue_PassesThroughUnchecked()
    {
        // Pin current (non-validating) behaviour: HasLifetime / direct annotation
        // accept negative values and emit them verbatim. ClickHouse will reject
        // the resulting DDL, but the EF.CH layer doesn't pre-validate. If a future
        // change adds validation, this test will fail loudly and force a docs
        // update on the new contract.
        var sql = GenerateDictionarySql(op =>
        {
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMin, 0);
            op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLifetimeMax, -10);
        });

        Assert.Contains("LIFETIME(-10)", sql);
    }

    private static string GenerateDictionarySql(Action<CreateTableOperation> configureAnnotations)
    {
        using var ctx = new LifetimeTestContext(new DbContextOptionsBuilder<LifetimeTestContext>()
            .UseClickHouse("Host=localhost;Database=test")
            .Options);
        var generator = ((IInfrastructure<IServiceProvider>)ctx).Instance
            .GetService<IMigrationsSqlGenerator>()!;

        var op = new CreateTableOperation
        {
            Name = "lifetime_dict",
            Columns =
            {
                new AddColumnOperation { Name = "Id", ClrType = typeof(ulong), ColumnType = "UInt64" },
                new AddColumnOperation { Name = "Name", ClrType = typeof(string), ColumnType = "String" }
            }
        };
        op.AddAnnotation(ClickHouseAnnotationNames.Dictionary, true);
        op.AddAnnotation(ClickHouseAnnotationNames.DictionarySource, "lifetime_source");
        op.AddAnnotation(ClickHouseAnnotationNames.DictionaryKeyColumns, new[] { "Id" });
        op.AddAnnotation(ClickHouseAnnotationNames.DictionaryLayout, DictionaryLayout.Hashed);
        configureAnnotations(op);

        var commands = generator.Generate(new[] { op });
        return string.Join("\n", commands.Select(c => c.CommandText));
    }

    private sealed class LifetimeTestContext(DbContextOptions<LifetimeTestContext> options) : DbContext(options)
    {
    }
}
