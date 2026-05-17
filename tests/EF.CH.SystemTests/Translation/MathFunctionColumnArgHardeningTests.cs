using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Translation;

/// <summary>
/// Hardening: pin that <see cref="Math"/> functions called with a <b>column</b>
/// argument actually translate to server-side SQL. The pre-existing
/// <c>MathFunctionCoverageTests</c> exercises every registered method — but
/// every trig / log test uses constants (<c>Math.Sin(0)</c>, <c>Math.Log(Math.E)</c>),
/// which C# / EF Core constant-fold client-side before the translator runs.
/// Constant-folded queries pass even when the translator is silently broken
/// (the F28 / Math.Min/Max pattern). This file covers the column-arg path so
/// a silent-client-eval regression has a test that fires.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class MathFunctionColumnArgHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public MathFunctionColumnArgHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task Sin_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Sin(r.X)).ToQueryString();
        // Server-side: the emitted SQL must call sin(...) on the column. If the
        // method silently client-evals, the SQL just SELECTs the column.
        Assert.Contains("sin", sql, StringComparison.OrdinalIgnoreCase);

        var v = await ctx.Rows.Select(r => Math.Sin(r.X)).FirstAsync();
        Assert.Equal(Math.Sin(0.5), v, 6);
    }

    [Fact]
    public async Task Cos_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Cos(r.X)).ToQueryString();
        Assert.Contains("cos", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Tan_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Tan(r.X)).ToQueryString();
        Assert.Contains("tan", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Log_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Log(r.X)).ToQueryString();
        Assert.Contains("log", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Log10_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Log10(r.X)).ToQueryString();
        Assert.Contains("log10", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Log2_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Log2(r.X)).ToQueryString();
        Assert.Contains("log2", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Exp_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Exp(r.X)).ToQueryString();
        Assert.Contains("exp", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Cbrt_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Cbrt(r.X)).ToQueryString();
        Assert.Contains("cbrt", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Asin_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Asin(r.X)).ToQueryString();
        Assert.Contains("asin", sql, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Sinh_OfColumn_TranslatesServerSide()
    {
        await using var ctx = await SeededAsync();
        var sql = ctx.Rows.Select(r => Math.Sinh(r.X)).ToQueryString();
        Assert.Contains("sinh", sql, StringComparison.OrdinalIgnoreCase);
    }

    private async Task<Ctx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.Add(new Row { Id = 1, X = 0.5 });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class Row
    {
        public uint Id { get; set; }
        public double X { get; set; }
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Row> Rows => Set<Row>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Row>(e =>
            {
                e.ToTable("MathColumnArg_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
