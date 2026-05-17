using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: pin behaviour when a subquery legitimately returns zero rows.
/// Distinct from <see cref="EmptyInClauseHardeningTests"/> (empty client-side
/// list) — this is a server-side IN/EXISTS over a child table that happens
/// to be empty at query time. The outer query must still execute cleanly and
/// return the well-defined result (zero rows for IN with empty, all rows for
/// NOT IN with empty, etc.).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class EmptySubqueryHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public EmptySubqueryHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task InSubquery_OverEmptyChildTable_ReturnsZeroRows()
    {
        await using var ctx = await SeededAsync(populateChildren: false);

        // Outer query: parents whose Id is in (empty children Ids).
        var rows = await ctx.Parents
            .Where(p => ctx.Children.Select(c => c.ParentId).Contains(p.Id))
            .ToListAsync();

        Assert.Empty(rows);
    }

    [Fact]
    public async Task NotInSubquery_OverEmptyChildTable_ReturnsAllOuterRows()
    {
        await using var ctx = await SeededAsync(populateChildren: false);

        var rows = await ctx.Parents
            .Where(p => !ctx.Children.Select(c => c.ParentId).Contains(p.Id))
            .OrderBy(p => p.Id)
            .ToListAsync();

        // All 5 parents survive because the negated empty set excludes nothing.
        Assert.Equal(5, rows.Count);
    }

    [Fact]
    public async Task AnySubquery_OverEmptyChildTable_ReturnsFalse()
    {
        // Top-level Any() against an empty source must yield false, not throw.
        await using var ctx = await SeededAsync(populateChildren: false);

        var any = await ctx.Children.AnyAsync();
        Assert.False(any);
    }

    [Fact]
    public async Task ScalarCountSubquery_OverEmptyChildTable_ReturnsZero()
    {
        // Top-level Count() on empty source must yield 0 — pin distinct from
        // the audit-surfaced bug where correlated scalar subqueries return
        // NULL instead of 0 in projection.
        await using var ctx = await SeededAsync(populateChildren: false);

        var n = await ctx.Children.CountAsync();
        Assert.Equal(0, n);
    }

    private async Task<EmptySubCtx> SeededAsync(bool populateChildren)
    {
        var ctx = TestContextFactory.Create<EmptySubCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= 5; i++)
            ctx.Parents.Add(new ParentRow { Id = i });
        if (populateChildren)
        {
            ctx.Children.Add(new ChildRow { Id = 100, ParentId = 1 });
        }
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class ParentRow
    {
        public uint Id { get; set; }
    }

    public sealed class ChildRow
    {
        public uint Id { get; set; }
        public uint ParentId { get; set; }
    }

    public sealed class EmptySubCtx(DbContextOptions<EmptySubCtx> o) : DbContext(o)
    {
        public DbSet<ParentRow> Parents => Set<ParentRow>();
        public DbSet<ChildRow> Children => Set<ChildRow>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<ParentRow>(e =>
            {
                e.ToTable("EmptySubquery_Parents");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
            mb.Entity<ChildRow>(e =>
            {
                e.ToTable("EmptySubquery_Children");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
        }
    }
}
