using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: edge cases of the F35a/F35b fix
/// (<c>ClickHouseSqlNullabilityProcessor.VisitIn</c> inline-expands the
/// parameterised array as a typed <c>CAST([…], 'Array(T)')</c> constant when
/// <c>ClickHouse.Driver</c> can't bind the element type correctly — DateTime
/// fractional-precision mismatch, Nullable&lt;T&gt; struct marshalling, etc.).
/// The primary fix is covered by <see cref="EmptyContainsTypeMatrixHardeningTests"/>;
/// this file pins the awkward shapes that future refactors could regress.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EmptyContainsInlineExpansionHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EmptyContainsInlineExpansionHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DateTimeArrayContains_AsListGenericCollection_StillInlineExpands()
    {
        // The element-type detection must cover List<DateTime> as well as DateTime[].
        await using var ctx = await SeededAsync();

        var ats = new List<DateTime>
        {
            new(2026, 1, 2, 0, 0, 0, DateTimeKind.Utc),
            new(2026, 1, 4, 0, 0, 0, DateTimeKind.Utc),
        };
        var hits = await ctx.Rows
            .Where(r => ats.Contains(r.At))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task NullableArrayContains_WithNullElement_IncludesNulls()
    {
        // The Nullable<int>[] inline expansion must emit `NULL` for null elements
        // (not the .NET runtime struct's HasValue=false/Value=0 layout). A row whose
        // NullableScore is NULL should match when NULL is in the search array.
        await using var ctx = await SeededAsync();

        var scores = new int?[] { null, 100 };
        var hits = await ctx.Rows
            .Where(r => scores.Contains(r.NullableScore))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // NullableScore per row: 100, null, 300, null. Search = [null, 100].
        // Rows whose NullableScore is in {null, 100}: 1 (100), 2 (null), 4 (null).
        Assert.Equal(new uint[] { 1, 2, 4 }, hits);
    }

    [Fact]
    public async Task NullableDateTimeArrayContains_TranslatesServerSide()
    {
        // Nullable<DateTime>[] hits both fix arms simultaneously: Nullable<T>
        // (needs flat null/value emission) and DateTime (needs 3-digit precision +
        // typed array CAST). Confirm both happen.
        await using var ctx = await SeededAsync();

        var ats = new DateTime?[]
        {
            new(2026, 1, 2, 0, 0, 0, DateTimeKind.Utc),
            null,
            new(2026, 1, 4, 0, 0, 0, DateTimeKind.Utc),
        };
        var hits = await ctx.Rows
            .Where(r => ats.Contains((DateTime?)r.At))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // r.At is non-nullable; nulls in `ats` don't match anything.
        // Matches: rows 2 (2026-01-02) and 4 (2026-01-04).
        Assert.Equal(new uint[] { 2, 4 }, hits);
    }

    [Fact]
    public async Task DateTimeArrayContains_LongArray_HandlesManyElements()
    {
        // Cache is disabled for these queries; pin that a moderately long array
        // still works correctly with no truncation / overflow.
        await using var ctx = await SeededAsync();

        var baseDate = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var ats = Enumerable.Range(0, 50).Select(i => baseDate.AddDays(i)).ToArray();
        var hits = await ctx.Rows
            .Where(r => ats.Contains(r.At))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Seeded rows have At = 2026-01-01..2026-01-04, all within the 50-day search range.
        Assert.Equal(new uint[] { 1, 2, 3, 4 }, hits);
    }

    [Fact]
    public async Task NullableLongArrayContains_TranslatesServerSide()
    {
        // Nullable.GetUnderlyingType drives the detection; verify it works for
        // long? not just int?.
        await using var ctx = await SeededAsync();

        var scores = new long?[] { 100L, 300L };
        var hits = await ctx.Rows
            .Where(r => r.NullableScore.HasValue && scores.Contains((long?)r.NullableScore.Value))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, hits);
    }

    [Fact]
    public async Task DateTimeArrayContains_RepeatedCalls_BothSucceed()
    {
        // The cache-disable is per-call; repeated invocations must each compile
        // their own SQL and bind the current array's values, not the first call's.
        await using var ctx = await SeededAsync();

        var first = new[] { new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc) };
        var second = new[] { new DateTime(2026, 1, 3, 0, 0, 0, DateTimeKind.Utc) };

        var hitsFirst = await ctx.Rows.Where(r => first.Contains(r.At)).Select(r => r.Id).ToListAsync();
        var hitsSecond = await ctx.Rows.Where(r => second.Contains(r.At)).Select(r => r.Id).ToListAsync();

        Assert.Equal(new uint[] { 1 }, hitsFirst);
        Assert.Equal(new uint[] { 3 }, hitsSecond);
    }

    [Fact]
    public async Task NullableIntArrayContains_ProjectsEntityProperty_StillTranslates()
    {
        // The user might select the column they're filtering on. The inline-expand
        // path must not interfere with downstream projection of the same column.
        await using var ctx = await SeededAsync();

        var scores = new int?[] { 100, 300 };
        var rows = await ctx.Rows
            .Where(r => scores.Contains(r.NullableScore))
            .OrderBy(r => r.Id)
            .Select(r => new { r.Id, r.NullableScore })
            .ToListAsync();

        Assert.Equal(2, rows.Count);
        Assert.Equal((1u, 100), (rows[0].Id, rows[0].NullableScore));
        Assert.Equal((3u, 300), (rows[1].Id, rows[1].NullableScore));
    }

    private async Task<EdgeCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EdgeCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new EdgeRow { Id = 1, At = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc), NullableScore = 100 },
            new EdgeRow { Id = 2, At = new DateTime(2026, 1, 2, 0, 0, 0, DateTimeKind.Utc), NullableScore = null },
            new EdgeRow { Id = 3, At = new DateTime(2026, 1, 3, 0, 0, 0, DateTimeKind.Utc), NullableScore = 300 },
            new EdgeRow { Id = 4, At = new DateTime(2026, 1, 4, 0, 0, 0, DateTimeKind.Utc), NullableScore = null });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class EdgeRow
    {
        public uint Id { get; set; }
        public DateTime At { get; set; }
        public int? NullableScore { get; set; }
    }

    public sealed class EdgeCtx(DbContextOptions<EdgeCtx> o) : DbContext(o)
    {
        public DbSet<EdgeRow> Rows => Set<EdgeRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EdgeRow>(e =>
            {
                e.ToTable("EmptyContainsInlineEdge_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
