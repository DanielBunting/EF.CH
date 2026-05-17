using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: sibling matrix to F10 (empty <c>Contains([])</c> poisons the
/// compiled-query cache for <c>uint</c> arrays). The bug is in EF Core's
/// short-circuit + compiled-query-key path, so it likely repeats across
/// every CLR key type. <see cref="EmptyInClauseHardeningTests"/> covers
/// <c>uint</c> and <c>string</c>; this test extends to <c>Guid</c>,
/// <c>DateTime</c>, <c>decimal</c>, <c>Nullable(Int32)</c>, and the
/// <c>!emptyList.Contains(...)</c> negation path.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EmptyContainsTypeMatrixHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EmptyContainsTypeMatrixHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task EmptyThenNonEmpty_GuidKey_BothExecuteCorrectly()
    {
        // Sibling of F10: same compiled-query-cache-poisoning hypothesis,
        // but with Guid keys. If F10's root cause is the empty-collection
        // short-circuit baking a parameter-less plan into the cache,
        // subsequent non-empty calls miss the binding and throw.
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<Guid>().Contains(r.Token)).ToListAsync();

        var ids = new[] { GuidFor(1), GuidFor(3) };
        var hits = await ctx.Rows
            .Where(r => ids.Contains(r.Token))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, hits);
    }

    [Fact]
    public async Task EmptyThenNonEmpty_DateTimeKey_BothExecuteCorrectly()
    {
        // Sibling of F10: DateTime-keyed Contains.
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<DateTime>().Contains(r.At)).ToListAsync();

        var ats = new[] {
            new DateTime(2026,1,2,0,0,0,DateTimeKind.Utc),
            new DateTime(2026,1,4,0,0,0,DateTimeKind.Utc) };
        var hits = await ctx.Rows
            .Where(r => ats.Contains(r.At))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task EmptyThenNonEmpty_DecimalKey_BothExecuteCorrectly()
    {
        // Sibling of F10: decimal-keyed Contains.
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<decimal>().Contains(r.Amount)).ToListAsync();

        var amts = new[] { 200.50m, 400.00m };
        var hits = await ctx.Rows
            .Where(r => amts.Contains(r.Amount))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task EmptyThenNonEmpty_NullableIntKey_BothExecuteCorrectly()
    {
        // Sibling of F10: nullable int Contains. Empty-collection short-
        // circuit may interact badly with the nullable-column comparison
        // shape (`Id IS NULL OR Id IN (...)`).
        await using var ctx = await SeededAsync();

        _ = await ctx.Rows.Where(r => Array.Empty<int?>().Contains(r.NullableScore)).ToListAsync();

        var scores = new int?[] { 100, 300 };
        var hits = await ctx.Rows
            .Where(r => scores.Contains(r.NullableScore))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, hits);
    }

    [Fact]
    public async Task EmptyThenNonEmpty_NegatedContains_BothExecuteCorrectly()
    {
        // Sibling of F10: `!emptyList.Contains(x)` short-circuits to "true"
        // client-side. If the cache baking captures the short-circuit, the
        // next call with a populated list silently degrades. Pin both orders.
        await using var ctx = await SeededAsync();

        // First, empty-negated returns all rows (already F10-tested for uint
        // but pin again here as a baseline before the populated call).
        var all = await ctx.Rows
            .Where(r => !Array.Empty<uint>().Contains(r.Id))
            .Select(r => r.Id)
            .ToListAsync();
        Assert.Equal(4, all.Count);

        // Now a populated negation must exclude exactly those ids.
        var ids = new uint[] { 1, 3 };
        var hits = await ctx.Rows
            .Where(r => !ids.Contains(r.Id))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    private async Task<TypeMatrixCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<TypeMatrixCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new TypeMatrixRow { Id = 1, Token = GuidFor(1), At = new DateTime(2026,1,1,0,0,0,DateTimeKind.Utc), Amount = 100.25m, NullableScore = 100 },
            new TypeMatrixRow { Id = 2, Token = GuidFor(2), At = new DateTime(2026,1,2,0,0,0,DateTimeKind.Utc), Amount = 200.50m, NullableScore = null },
            new TypeMatrixRow { Id = 3, Token = GuidFor(3), At = new DateTime(2026,1,3,0,0,0,DateTimeKind.Utc), Amount = 300.75m, NullableScore = 300 },
            new TypeMatrixRow { Id = 4, Token = GuidFor(4), At = new DateTime(2026,1,4,0,0,0,DateTimeKind.Utc), Amount = 400.00m, NullableScore = null });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    private static Guid GuidFor(int seed) =>
        new Guid($"00000000-0000-0000-0000-{seed:D12}");

    public sealed class TypeMatrixRow
    {
        public uint Id { get; set; }
        public Guid Token { get; set; }
        public DateTime At { get; set; }
        public decimal Amount { get; set; }
        public int? NullableScore { get; set; }
    }

    public sealed class TypeMatrixCtx(DbContextOptions<TypeMatrixCtx> o) : DbContext(o)
    {
        public DbSet<TypeMatrixRow> Rows => Set<TypeMatrixRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TypeMatrixRow>(e =>
            {
                e.ToTable("EmptyContainsTypeMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Amount).HasColumnType("Decimal(18, 4)");
            });
    }
}
