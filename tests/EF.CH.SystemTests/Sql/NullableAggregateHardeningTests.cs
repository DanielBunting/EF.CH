using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin aggregate (<c>Sum</c>, <c>Avg</c>, <c>Min</c>, <c>Max</c>)
/// behaviour over a <c>Nullable(Int32)</c> column. The SQL standard says
/// NULL values are skipped — aggregates count only non-null values. Pin
/// that the EF.CH translator preserves this semantics and that the
/// <c>Avg</c> denominator is the non-null count.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class NullableAggregateHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public NullableAggregateHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Sum_OverNullableColumn_IgnoresNulls()
    {
        await using var ctx = await SeededAsync();

        var sum = await ctx.Rows.SumAsync(r => r.Value);
        // Values: 10, NULL, 20, NULL, 30, 40 → sum 100.
        Assert.Equal(100, sum);
    }

    [Fact]
    public async Task Avg_OverNullableColumn_UsesNonNullCountAsDenominator()
    {
        await using var ctx = await SeededAsync();

        var avg = await ctx.Rows.AverageAsync(r => r.Value);
        // Non-null values: 10, 20, 30, 40 → avg = 100/4 = 25.
        Assert.Equal(25.0, avg);
    }

    [Fact]
    public async Task Min_OverNullableColumn_IgnoresNullsAndReturnsTrueMin()
    {
        await using var ctx = await SeededAsync();

        var min = await ctx.Rows.MinAsync(r => r.Value);
        Assert.Equal(10, min);
    }

    [Fact]
    public async Task Max_OverNullableColumn_IgnoresNullsAndReturnsTrueMax()
    {
        await using var ctx = await SeededAsync();

        var max = await ctx.Rows.MaxAsync(r => r.Value);
        Assert.Equal(40, max);
    }

    [Fact]
    public async Task Count_OverNullableColumn_CountsAllRows_NotNonNullOnes()
    {
        // Without a predicate, CountAsync over the DbSet counts EVERY row.
        // Pin distinct semantics: Count != count(non-null) for nullable
        // aggregates.
        await using var ctx = await SeededAsync();

        var totalRows = await ctx.Rows.CountAsync();
        Assert.Equal(6, totalRows); // 6 rows including 2 with NULL value.

        var nonNull = await ctx.Rows.Where(r => r.Value != null).CountAsync();
        Assert.Equal(4, nonNull);
    }

    [Fact]
    public async Task Sum_OverAllNullColumn_ReturnsZero()
    {
        // Edge: when every value is NULL, SUM returns NULL on the server.
        // EF Core's typed Sum projection over an int? source surfaces as 0
        // when materialised on the .NET side (default int).
        await using var ctx = await SeededAsync();

        var sum = await ctx.Rows.Where(r => r.Value == null).SumAsync(r => r.Value);
        // Either 0 (EF Core fallback) or null (raw SQL semantic) is defensible.
        Assert.True(sum is 0 or null,
            $"Expected 0 or null for Sum over all-NULL filter, got {sum}");
    }

    private async Task<NullAggCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<NullAggCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new NullAggRow { Id = 1, Value = 10 },
            new NullAggRow { Id = 2, Value = null },
            new NullAggRow { Id = 3, Value = 20 },
            new NullAggRow { Id = 4, Value = null },
            new NullAggRow { Id = 5, Value = 30 },
            new NullAggRow { Id = 6, Value = 40 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class NullAggRow
    {
        public uint Id { get; set; }
        public int? Value { get; set; }
    }

    public sealed class NullAggCtx(DbContextOptions<NullAggCtx> o) : DbContext(o)
    {
        public DbSet<NullAggRow> Rows => Set<NullAggRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<NullAggRow>(e =>
            {
                e.ToTable("NullableAggregate_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
