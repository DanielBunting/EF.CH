using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin a CLR enum property's mapping to ClickHouse storage and
/// LINQ filtering behaviour. C# enums typically map to one of:
/// <list type="bullet">
///   <item>Underlying integer type (Int32 by default).</item>
///   <item>ClickHouse <c>Enum8</c> / <c>Enum16</c> via explicit conversion.</item>
///   <item>String via value converter.</item>
/// </list>
/// Pin which the provider produces by default plus that WHERE on enum
/// translates correctly.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EnumPropertyHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EnumPropertyHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    public enum Status : byte
    {
        Pending = 1,
        Active = 2,
        Archived = 3,
    }

    [Fact]
    public async Task EnumProperty_StoresAsUnderlyingInteger()
    {
        await using var ctx = await SeededAsync();

        // Native mapping: EF.CH maps a C# enum directly to ClickHouse Enum8
        // (preserves the name→value mapping server-side) rather than dropping
        // to the underlying integer type. Pin both the type kind and that the
        // enum-member names appear in the column type definition.
        var colType = await RawClickHouse.ColumnTypeAsync(Conn,
            "EnumProperty_Rows", "Status");
        Assert.StartsWith("Enum8", colType);
        Assert.Contains("'Active'", colType);
        Assert.Contains("'Pending'", colType);
        Assert.Contains("'Archived'", colType);
    }

    [Fact]
    public async Task EnumProperty_RoundTrips()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(Status.Pending, row.Status);

        var row2 = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal(Status.Archived, row2.Status);
    }

    [Fact]
    public async Task EnumProperty_InWhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var actives = await ctx.Rows
            .Where(r => r.Status == Status.Active)
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Active rows: 2 and 4.
        Assert.Equal(new uint[] { 2, 4 }, actives);
    }

    [Fact]
    public async Task EnumProperty_IsContained_TranslatesToInClause()
    {
        await using var ctx = await SeededAsync();

        var allowed = new[] { Status.Pending, Status.Archived };
        var matched = await ctx.Rows
            .Where(r => allowed.Contains(r.Status))
            .OrderBy(r => r.Id)
            .Select(r => r.Id)
            .ToListAsync();

        // Pending and Archived rows.
        Assert.Equal(new uint[] { 1, 3, 5 }, matched);
    }

    [Fact]
    public async Task EnumProperty_ProjectedDirectly_ReturnsTypedEnumValues()
    {
        // Pin the read path: projecting r.Status directly must surface the typed
        // enum, not the underlying string/int. EnumToStringConverter's
        // ConvertFromProvider (Enum.Parse<TEnum>) is what materialises the value.
        await using var ctx = await SeededAsync();

        var values = await ctx.Rows
            .OrderBy(r => r.Id)
            .Select(r => r.Status)
            .ToListAsync();

        // Compile-time check: the projection's element type is Status, not string.
        Assert.IsType<List<Status>>(values);
        Assert.Equal(
            new[] { Status.Pending, Status.Active, Status.Archived, Status.Active, Status.Archived },
            values);
    }

    private async Task<EpCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<EpCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new EpRow { Id = 1, Status = Status.Pending },
            new EpRow { Id = 2, Status = Status.Active },
            new EpRow { Id = 3, Status = Status.Archived },
            new EpRow { Id = 4, Status = Status.Active },
            new EpRow { Id = 5, Status = Status.Archived });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class EpRow
    {
        public uint Id { get; set; }
        public Status Status { get; set; }
    }

    public sealed class EpCtx(DbContextOptions<EpCtx> o) : DbContext(o)
    {
        public DbSet<EpRow> Rows => Set<EpRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<EpRow>(e =>
            {
                e.ToTable("EnumProperty_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
