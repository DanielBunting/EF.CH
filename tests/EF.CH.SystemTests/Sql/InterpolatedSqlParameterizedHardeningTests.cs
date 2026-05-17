using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Sql;

/// <summary>
/// Hardening: sibling paths to F22–F26 (positional <c>{0}</c> parameter
/// binding broken on <c>FromSqlRaw</c> / <c>ExecuteSqlRaw</c>). The relational
/// parameter pipeline is shared with <c>FromSqlInterpolated</c>,
/// <c>ExecuteSqlInterpolated</c>, compiled queries, and
/// <see cref="ClickHouseFunctions.RawSql{T}"/>; any of those may exhibit the
/// same <c>UNKNOWN_IDENTIFIER 'p0'</c> failure or — worse — fall through to
/// string concatenation and expose users to injection.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class InterpolatedSqlParameterizedHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public InterpolatedSqlParameterizedHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ExecuteSqlInterpolatedAsync_WithAdversarialQuote_DoesNotInject()
    {
        // Sibling of F26 (FromSqlRaw_WithAdversarialQuoteInParameter_DoesNotInject)
        // but on the ExecuteSql side. If the interpolated path falls back to
        // concatenation, the table is dropped by the adversarial payload.
        await using var ctx = await SeededAsync();

        const string adversarial = "patched'; DROP TABLE \"InterpRaw_Rows\"; --";

        try
        {
            await ctx.Database.ExecuteSqlInterpolatedAsync(
                $"ALTER TABLE \"InterpRaw_Rows\" UPDATE Note = {adversarial} WHERE Id = 1");
        }
        catch
        {
            // Failure is acceptable; only injection is the security concern.
        }

        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "InterpRaw_Rows"));
    }

    [Fact]
    public async Task FromSqlInterpolated_WithMixedTypes_BindsAllParameters()
    {
        // Pin: multi-parameter interpolated SQL with mixed CLR types
        // (uint, string, DateTime) all reach ClickHouse as bound parameters,
        // not concatenated literals. If F22-class binding is broken here too
        // this will fail with UNKNOWN_IDENTIFIER on one of the parameters.
        await using var ctx = await SeededAsync();

        uint minId = 2u;
        string prefix = "n";
        DateTime cutoff = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        var rows = await ctx.Rows
            .FromSql($"SELECT Id, Note, CreatedAt FROM \"InterpRaw_Rows\" WHERE Id >= {minId} AND startsWith(Note, {prefix}) AND CreatedAt >= {cutoff}")
            .OrderBy(r => r.Id)
            .ToListAsync();

        // Seeded: row 2 Note=note-two CreatedAt=2026-01-02; row 3 Note=note-three CreatedAt=2026-01-03;
        // row 4 Note=other CreatedAt=2026-01-04 — startsWith("other","n") is false.
        Assert.Equal(2, rows.Count);
        Assert.Equal(2u, rows[0].Id);
        Assert.Equal(3u, rows[1].Id);
    }

    [Fact]
    public async Task ParameterisedQuery_ReusedWithDistinctValues_BindsEachInvocationIndependently()
    {
        // Pin: the same LINQ shape executed twice with different captured
        // parameter values must bind the new value on each invocation. A
        // cache-poisoning regression (sibling of F10) would return the first
        // call's row(s) for the second invocation.
        await using var ctx = await SeededAsync();

        async Task<string?> ByIdAsync(uint id) =>
            await ctx.Rows.Where(r => r.Id == id).Select(r => r.Note).FirstOrDefaultAsync();

        var first = await ByIdAsync(1u);
        var second = await ByIdAsync(3u);

        Assert.Equal("note-one", first);
        Assert.Equal("note-three", second);
    }

    [Fact]
    public async Task ClickHouseFunctionsRawSql_InProjection_EmitsRawSqlServerSide()
    {
        // Pin: ClickHouseFunctions.RawSql<T> exists for raw SQL fragments in
        // LINQ projections (see Extensions/ClickHouseFunctions.cs:45). The
        // common pattern is `Select(r => ClickHouseFunctions.RawSql<int>("toInt32(Id) * 2"))`.
        // The sibling concern: does the raw fragment translate at all, and is
        // it emitted verbatim without parameterising what looks like a literal?
        await using var ctx = await SeededAsync();

        var doubled = await ctx.Rows
            .Where(r => r.Id == 2)
            .Select(r => ClickHouseFunctions.RawSql<long>("toInt64(Id) * 2"))
            .ToListAsync();

        Assert.Single(doubled);
        Assert.Equal(4L, doubled[0]);
    }

    [Fact]
    public async Task FromSqlInterpolated_WithLikePatternParameter_EscapesOnlyValue()
    {
        // Pin: an interpolated LIKE pattern reaches ClickHouse as a parameter
        // value, NOT as concatenated literal. Without proper parameterisation
        // a value of "%" would match all rows (false positive — also an
        // injection-adjacent shape).
        await using var ctx = await SeededAsync();

        // Pattern matching only "note-%" — should not match "other".
        string pattern = "note-%";
        var rows = await ctx.Rows
            .FromSql($"SELECT Id, Note, CreatedAt FROM \"InterpRaw_Rows\" WHERE Note LIKE {pattern}")
            .ToListAsync();

        Assert.Equal(3, rows.Count);
        Assert.DoesNotContain(rows, r => r.Note == "other");
    }

    private async Task<InterpRawCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<InterpRawCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new InterpRawRow { Id = 1, Note = "note-one",   CreatedAt = new DateTime(2026,1,1,0,0,0,DateTimeKind.Utc) },
            new InterpRawRow { Id = 2, Note = "note-two",   CreatedAt = new DateTime(2026,1,2,0,0,0,DateTimeKind.Utc) },
            new InterpRawRow { Id = 3, Note = "note-three", CreatedAt = new DateTime(2026,1,3,0,0,0,DateTimeKind.Utc) },
            new InterpRawRow { Id = 4, Note = "other",      CreatedAt = new DateTime(2026,1,4,0,0,0,DateTimeKind.Utc) });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class InterpRawRow
    {
        public uint Id { get; set; }
        public string Note { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
    }

    public sealed class InterpRawCtx(DbContextOptions<InterpRawCtx> o) : DbContext(o)
    {
        public DbSet<InterpRawRow> Rows => Set<InterpRawRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<InterpRawRow>(e =>
            {
                e.ToTable("InterpRaw_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
