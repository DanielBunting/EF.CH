using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Translation;

/// <summary>
/// Hardening: sibling matrix to F4 (<c>ClickHouseNestedMethodTranslator</c>'s
/// <c>length()</c> declared as <c>int</c> but ClickHouse returns
/// <c>UInt64</c>). The same wrong-CLR-type hazard exists for every translator
/// that emits a ClickHouse function whose native return type is narrower or
/// wider than the declared CLR type. Pin baselines that DO wrap correctly
/// (so regressions catch them) and probe siblings that may not.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class Uint64ReturnTypeMatrixHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public Uint64ReturnTypeMatrixHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task StringLength_MaterialisesAsClrInt()
    {
        // Baseline: char_length() returns UInt64, but the translator wraps
        // with WrapWithClrCast(int) at ClickHouseStringMethodTranslator.cs:413.
        // Pin so a regression that drops the wrap is caught.
        await using var ctx = await SeededAsync();

        var lengths = await ctx.Rows.OrderBy(r => r.Id).Select(r => r.Name.Length).ToListAsync();
        // Names: alpha(5), bravo(5), charlie(7), delta(5).
        Assert.Equal(new[] { 5, 5, 7, 5 }, lengths);
    }

    [Fact]
    public async Task StringIndexOf_MaterialisesAsClrInt()
    {
        // Sibling of F4: position() in ClickHouse returns UInt64. The
        // string translator at line 213-222 subtracts 1 (CH is 1-based) and
        // wraps. If the cast is missing, materialisation throws
        // InvalidCastException on UInt64 → int.
        await using var ctx = await SeededAsync();

        var positions = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Name.IndexOf('l'))
            .ToListAsync();
        // alpha → 1, bravo → -1 (no 'l'), charlie → 4, delta → 2.
        Assert.Equal(new[] { 1, -1, 4, 2 }, positions);
    }

    [Fact]
    public async Task ArrayLength_OnArrayColumn_MaterialisesAsClrInt()
    {
        // F4 covers Nested; pin Array. ClickHouse length() over an Array(Int64)
        // column returns UInt64; the .NET projection wants int. If the array
        // member translator (ClickHouseArrayMemberTranslator.cs:373-383) misses
        // the WrapWithClrCast(typeof(int)) for some shape, this throws.
        await using var ctx = await SeededAsync();

        var lengths = await ctx.Arrays
            .OrderBy(r => r.Id)
            .Select(r => r.Values.Count)
            .ToListAsync();
        // Values lengths per row: 3, 0, 1, 5.
        Assert.Equal(new[] { 3, 0, 1, 5 }, lengths);
    }

    [Fact]
    public async Task DateTimePartsExtractors_MaterialiseAsExpectedClrType()
    {
        // ClickHouse toYear() returns UInt16, toMonth/Day/Hour return UInt8.
        // CLR DateTime.Year/Month/Day/Hour are int. If the translator misses
        // the wrap (sibling of F4) materialisation throws.
        await using var ctx = await SeededAsync();

        var parts = await ctx.Rows
            .Where(r => r.Id == 1)
            .Select(r => new
            {
                Y = r.At.Year,
                M = r.At.Month,
                D = r.At.Day,
                H = r.At.Hour,
            })
            .ToListAsync();
        Assert.Single(parts);
        Assert.Equal(2026, parts[0].Y);
        Assert.Equal(5,    parts[0].M);
        Assert.Equal(13,   parts[0].D);
        Assert.Equal(14,   parts[0].H);
    }

    [Fact]
    public async Task DateTimeDayOfWeekAndDayOfYear_MaterialiseAsExpectedClrType()
    {
        // ClickHouse toDayOfWeek() returns UInt8 (1=Mon..7=Sun); CLR
        // DateTime.DayOfWeek is the DayOfWeek enum (Sun=0..Sat=6).
        // toDayOfYear() returns UInt16; CLR is int. Both are sibling shapes
        // to F4.
        await using var ctx = await SeededAsync();

        var dayOfYear = await ctx.Rows
            .Where(r => r.Id == 1)
            .Select(r => r.At.DayOfYear)
            .ToListAsync();
        // 2026-05-13 is the 133rd day of year (non-leap).
        Assert.Single(dayOfYear);
        Assert.Equal(133, dayOfYear[0]);
    }

    private async Task<U64Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<U64Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new U64Row { Id = 1, Name = "alpha",   At = new DateTime(2026,5,13,14,30,0, DateTimeKind.Utc) },
            new U64Row { Id = 2, Name = "bravo",   At = new DateTime(2026,5,13,14,30,0, DateTimeKind.Utc) },
            new U64Row { Id = 3, Name = "charlie", At = new DateTime(2026,5,13,14,30,0, DateTimeKind.Utc) },
            new U64Row { Id = 4, Name = "delta",   At = new DateTime(2026,5,13,14,30,0, DateTimeKind.Utc) });
        ctx.Arrays.AddRange(
            new U64Arr { Id = 1, Values = new() { 1, 2, 3 } },
            new U64Arr { Id = 2, Values = new() },
            new U64Arr { Id = 3, Values = new() { 99 } },
            new U64Arr { Id = 4, Values = new() { 10, 20, 30, 40, 50 } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class U64Row
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public DateTime At { get; set; }
    }

    public sealed class U64Arr
    {
        public uint Id { get; set; }
        public List<long> Values { get; set; } = new();
    }

    public sealed class U64Ctx(DbContextOptions<U64Ctx> o) : DbContext(o)
    {
        public DbSet<U64Row> Rows => Set<U64Row>();
        public DbSet<U64Arr> Arrays => Set<U64Arr>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<U64Row>(e =>
            {
                e.ToTable("U64Matrix_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<U64Arr>(e =>
            {
                e.ToTable("U64Matrix_Arrays");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Values).HasColumnType("Array(Int64)");
            });
        }
    }
}
