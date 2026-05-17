using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Types;

/// <summary>
/// Hardening: pin .NET 6+ <see cref="DateOnly"/> and <see cref="TimeOnly"/>
/// type mappings to ClickHouse columns. These types are common in modern
/// .NET code; if the provider doesn't have explicit mappings, EF Core will
/// either fall back to a stringified representation, throw, or silently
/// promote to <c>DateTime</c> losing semantics. Pin the actual behaviour.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class DateOnlyTimeOnlyHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public DateOnlyTimeOnlyHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task DateOnly_RoundTrips_PreservingExactDate()
    {
        await using var ctx = await SeededAsync();

        var row = await ctx.Rows.SingleAsync(r => r.Id == 1);
        Assert.Equal(new DateOnly(2026, 5, 13), row.D);
    }

    [Fact]
    public async Task DateOnly_AtYearBoundaries_RoundTrips()
    {
        // Pin around the Date32 range. ClickHouse Date supports 1970-01-01
        // through 2149-06-06; Date32 1900-01-01 through 2299-12-31. Pin both
        // ends that are inside Date's narrower range.
        await using var ctx = await SeededAsync();

        var earliest = await ctx.Rows.SingleAsync(r => r.Id == 2);
        Assert.Equal(new DateOnly(1970, 1, 1), earliest.D);

        var latest = await ctx.Rows.SingleAsync(r => r.Id == 3);
        Assert.Equal(new DateOnly(2149, 1, 1), latest.D);
    }

    [Fact]
    public async Task DateOnly_InWhereClause_FiltersServerSide()
    {
        await using var ctx = await SeededAsync();

        var hits = await ctx.Rows
            .Where(r => r.D == new DateOnly(2026, 5, 13))
            .Select(r => r.Id)
            .ToListAsync();

        Assert.Single(hits);
        Assert.Equal(1u, hits[0]);
    }

    [Fact]
    public async Task DateOnly_OrderBy_SortsChronologically()
    {
        await using var ctx = await SeededAsync();

        var ordered = await ctx.Rows
            .OrderBy(r => r.D)
            .Select(r => r.Id)
            .ToListAsync();

        // Dates: row2 (1970), row1 (2026), row3 (2149).
        Assert.Equal(new uint[] { 2, 1, 3 }, ordered);
    }

    private async Task<DateOnlyCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<DateOnlyCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new DateOnlyRow { Id = 1, D = new DateOnly(2026, 5, 13) },
            new DateOnlyRow { Id = 2, D = new DateOnly(1970, 1, 1) },
            new DateOnlyRow { Id = 3, D = new DateOnly(2149, 1, 1) });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class DateOnlyRow
    {
        public uint Id { get; set; }
        public DateOnly D { get; set; }
    }

    public sealed class DateOnlyCtx(DbContextOptions<DateOnlyCtx> o) : DbContext(o)
    {
        public DbSet<DateOnlyRow> Rows => Set<DateOnlyRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DateOnlyRow>(e =>
            {
                e.ToTable("DateOnly_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.D).HasColumnType("Date");
            });
    }
}
