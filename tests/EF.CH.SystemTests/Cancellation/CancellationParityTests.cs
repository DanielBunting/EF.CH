using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Cancellation;

/// <summary>
/// Pin cancellation parity across the ClickHouse-specific async surface that the
/// audit's coverage map shows as MISSING or PARTIAL:
/// <c>ExecuteUpdateAsync</c>, <c>ExecuteDeleteAsync</c>,
/// <c>OptimizeTableAsync</c>, <c>TruncateTableAsync</c>,
/// <c>ReloadDictionaryAsync</c>, <c>EnsureCreatedAsync</c>,
/// <c>EnsureDeletedAsync</c>. Each fact pre-cancels the token and asserts an
/// <see cref="OperationCanceledException"/> propagates rather than the operation
/// silently completing or surfacing a provider-specific exception.
///
/// <para>
/// <see cref="System.Threading.CancellationToken"/> contract: a pre-cancelled
/// token should always throw promptly. EF Core's stock async methods honour
/// this; the EF.CH-specific extensions must too because they all delegate to
/// <c>Database.ExecuteSqlRawAsync(..., cancellationToken)</c> internally. If a
/// future change drops the token from any of those call sites, the matching
/// fact here fails loudly.
/// </para>
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class CancellationParityTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public CancellationParityTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task OptimizeTableAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.Add(new Row { Id = 1, V = 1 });
        await ctx.SaveChangesAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Database.OptimizeTableAsync("CancellationParityRows",
                cancellationToken: cts.Token));
    }

    [Fact]
    public async Task TruncateTableAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Database.TruncateTableAsync("CancellationParityRows",
                cancellationToken: cts.Token));
    }

    [Fact]
    public async Task ReloadDictionaryAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        // Targeting a non-existent dictionary name still exercises the same code
        // path (ExecuteSqlRawAsync); the cancellation must be checked before the
        // server-side error has a chance to surface.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Database.ReloadDictionaryAsync("not_a_real_dict", ct: cts.Token));
    }

    [Fact]
    public async Task ExecuteUpdateAsync_PreCancelled_Throws()
    {
        // EF Core 10 has ExecuteUpdateAsync on IQueryable. EF.CH's provider must
        // honour the cancellation token at the EF Core call boundary — this pin
        // catches a provider-level change that loses the token before it
        // reaches the driver.
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.Add(new Row { Id = 1, V = 1 });
        await ctx.SaveChangesAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Rows.Where(r => r.Id == 1)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.V, 999), cts.Token));
    }

    [Fact]
    public async Task ExecuteDeleteAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.Add(new Row { Id = 1, V = 1 });
        await ctx.SaveChangesAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Rows.Where(r => r.Id == 1).ExecuteDeleteAsync(cts.Token));
    }

    [Fact]
    public async Task EnsureCreatedAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Database.EnsureCreatedAsync(cts.Token));
    }

    [Fact]
    public async Task EnsureDeletedAsync_PreCancelled_Throws()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureCreatedAsync();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.Database.EnsureDeletedAsync(cts.Token));
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public int V { get; set; }
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("CancellationParityRows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
