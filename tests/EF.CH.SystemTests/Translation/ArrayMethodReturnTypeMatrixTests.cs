using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Translation;

/// <summary>
/// Hardening: sweep array method translations and pin that the CLR return type
/// each one declares matches what ClickHouse actually returns over the wire.
/// <see cref="NestedMethodRuntimeTranslationTests"/> caught one instance of
/// this bug class (the Nested translator's <c>length()</c> returns <c>UInt64</c>
/// but is declared as <c>int</c>, producing an InvalidCastException at the
/// row reader). The regular <c>ClickHouseArrayMethodTranslator</c> uses
/// <c>WrapWithClrCast</c> to convert <c>length()</c> to <c>Int32</c> client-side
/// (lines 248–255 in source); these tests pin every translation does the right
/// cast so a future translator addition that forgets the wrap is caught at CI
/// time rather than at production query time.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class ArrayMethodReturnTypeMatrixTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public ArrayMethodReturnTypeMatrixTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ArrayLength_OnIntArray_ProjectsAsInt32_WithoutOverflow()
    {
        await using var ctx = await SeededAsync();

        var lengths = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.Length)
            .ToListAsync();

        Assert.Equal(new[] { 3, 0, 1 }, lengths);
    }

    [Fact]
    public async Task EnumerableCount_OnIntArray_ProjectsAsInt32_WithoutOverflow()
    {
        await using var ctx = await SeededAsync();

        var counts = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.Count())
            .ToListAsync();

        Assert.Equal(new[] { 3, 0, 1 }, counts);
    }

    [Fact]
    public async Task EnumerableAny_OnIntArray_ProjectsAsBool()
    {
        await using var ctx = await SeededAsync();

        var any = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.Any())
            .ToListAsync();

        Assert.Equal(new[] { true, false, true }, any);
    }

    [Fact]
    public async Task EnumerableContains_OnIntArray_ProjectsAsBool()
    {
        await using var ctx = await SeededAsync();

        var has2 = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.Contains(2))
            .ToListAsync();

        // row 1: [1,2,3] → true; row 2: [] → false; row 3: [42] → false
        Assert.Equal(new[] { true, false, false }, has2);
    }

    [Fact]
    public async Task EnumerableContains_OnStringArray_ProjectsAsBool()
    {
        // String element-type uses a different ClickHouse function path; pin
        // that the bool return type still threads through correctly.
        await using var ctx = await SeededAsync();

        var hasBeta = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Tags.Contains("beta"))
            .ToListAsync();

        Assert.Equal(new[] { true, false, false }, hasBeta);
    }

    [Fact]
    public async Task EnumerableFirst_OnIntArray_ProjectsAsElementType()
    {
        await using var ctx = await SeededAsync();

        // First() on the empty array (row 2) would normally throw in LINQ-to-Objects;
        // the translator emits arrayElement(arr, 1) which returns the element type's
        // default for out-of-bounds. Use FirstOrDefault to keep the query well-defined
        // for that case.
        var firsts = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.FirstOrDefault())
            .ToListAsync();

        Assert.Equal(new[] { 1, 0, 42 }, firsts);
    }

    [Fact]
    public async Task EnumerableLast_OnIntArray_ProjectsAsElementType()
    {
        // arrayElement(arr, -1) — pin that negative-index path works and types
        // through correctly.
        await using var ctx = await SeededAsync();

        var lasts = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Numbers.LastOrDefault())
            .ToListAsync();

        Assert.Equal(new[] { 3, 0, 42 }, lasts);
    }

    [Fact]
    public async Task WherePredicate_OnArrayLength_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var ids = await ctx.Rows
            .Where(r => r.Numbers.Length > 0)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, ids);
    }

    private async Task<MatrixCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<MatrixCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new MatrixRow { Id = 1, Numbers = new[] { 1, 2, 3 }, Tags = new[] { "alpha", "beta", "gamma" } },
            new MatrixRow { Id = 2, Numbers = Array.Empty<int>(), Tags = Array.Empty<string>() },
            new MatrixRow { Id = 3, Numbers = new[] { 42 }, Tags = new[] { "lone" } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class MatrixRow
    {
        public uint Id { get; set; }
        public int[] Numbers { get; set; } = Array.Empty<int>();
        public string[] Tags { get; set; } = Array.Empty<string>();
    }

    public sealed class MatrixCtx(DbContextOptions<MatrixCtx> o) : DbContext(o)
    {
        public DbSet<MatrixRow> Rows => Set<MatrixRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<MatrixRow>(e =>
            {
                e.ToTable("ArrayMethodMatrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Numbers).HasColumnType("Array(Int32)");
                e.Property(x => x.Tags).HasColumnType("Array(String)");
            });
    }
}
