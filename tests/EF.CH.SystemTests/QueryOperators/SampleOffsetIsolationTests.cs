using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.QueryOperators;

/// <summary>
/// Pins that <c>Sample(fraction, offset)</c> doesn't leak its offset across
/// parallel async queries. <see cref="PreWhereConcurrentLeakTests"/> caught
/// the same class of bug for PREWHERE — the [ThreadStatic] storage that
/// dropped the predicate when the postprocessor and SQL generator landed on
/// different ThreadPool workers. The per-query <c>ClickHouseQueryStateRegistry</c>
/// was introduced to fix that. <c>Sample(fraction, offset)</c> adds a second
/// per-query parameter on top of <c>Sample(fraction)</c>, so it exercises a
/// distinct slot on the per-query context. Without this test, a future
/// regression in the offset slot could go unnoticed.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class SampleOffsetIsolationTests
{
    private const int TaskCount = 32;

    private readonly SingleNodeClickHouseFixture _fx;
    public SampleOffsetIsolationTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task ParallelSampleOffsetQueries_EmittedSqlContainsCallerOffset()
    {
        await SeedAsync();

        // ToQueryString() runs the query pipeline (translation + SQL generation)
        // without hitting the server. Run 32 of them in parallel, each with a
        // distinct offset. The offset literal must appear in each task's emitted
        // SQL. If the per-query state registry is racing, some tasks would see
        // another task's offset (or no offset at all).
        var failures = new System.Collections.Concurrent.ConcurrentBag<string>();

        for (var round = 0; round < 5; round++)
        {
            await Parallel.ForEachAsync(
                Enumerable.Range(0, TaskCount),
                new ParallelOptions { MaxDegreeOfParallelism = TaskCount },
                async (taskId, ct) =>
                {
                    // Offset values: distinct, non-round so SQL formatting doesn't
                    // strip trailing zeros and collide between tasks. taskId * 0.013
                    // produces 0, 0.013, 0.026, ... 0.403 — each emits as its full
                    // decimal in SQL, so a leak between two tasks is unambiguous.
                    var offset = taskId * 0.013;
                    var offsetLiteral = offset.ToString(System.Globalization.CultureInfo.InvariantCulture);

                    await using var ctx = TestContextFactory.Create<Ctx>(Conn);
                    await Task.Yield();
                    var sql = ctx.Items.Sample(0.1, offset).ToQueryString();

                    if (!sql.Contains($"OFFSET {offsetLiteral}", StringComparison.Ordinal))
                    {
                        failures.Add(
                            $"round {round} task {taskId} (offset={offsetLiteral}): " +
                            $"emitted SQL did not contain the offset literal. SQL:\n{sql}");
                    }
                });
        }

        Assert.True(failures.IsEmpty,
            "Sample offset leaked across parallel async queries:\n" +
            string.Join("\n---\n", failures.Take(5)));
    }

    [Fact]
    public async Task SampleWithOffset_InterleavedWithFractionOnly_OffsetSurvives()
    {
        // Mixed mode: even-indexed tasks use Sample(fraction, offset); odd-indexed
        // tasks use Sample(fraction) only. The state-registry slot for offset
        // must remain per-query — odd-indexed tasks must not pick up a residual
        // offset from a recent even-indexed task.
        await SeedAsync();

        var failures = new System.Collections.Concurrent.ConcurrentBag<string>();

        await Parallel.ForEachAsync(
            Enumerable.Range(0, TaskCount * 2),
            new ParallelOptions { MaxDegreeOfParallelism = TaskCount },
            async (taskId, ct) =>
            {
                await using var ctx = TestContextFactory.Create<Ctx>(Conn);
                if (taskId % 2 == 0)
                {
                    var offset = (taskId / 2) * 0.013;
                    var lit = offset.ToString(System.Globalization.CultureInfo.InvariantCulture);
                    var sql = ctx.Items.Sample(0.1, offset).ToQueryString();
                    if (!sql.Contains($"OFFSET {lit}", StringComparison.Ordinal))
                        failures.Add($"task {taskId} (with-offset): missing literal OFFSET {lit}. SQL:\n{sql}");
                }
                else
                {
                    var sql = ctx.Items.Sample(0.1).ToQueryString();
                    // A no-offset Sample must not include any "OFFSET" token in the
                    // SAMPLE clause; if it did, that's a leak from a sibling task.
                    if (sql.Contains("SAMPLE 0.1 OFFSET", StringComparison.Ordinal))
                        failures.Add($"task {taskId} (no-offset): saw OFFSET token. SQL:\n{sql}");
                }
            });

        Assert.True(failures.IsEmpty,
            "Sample offset slot leaked between with-offset and without-offset queries:\n" +
            string.Join("\n---\n", failures.Take(5)));
    }

    private async Task SeedAsync()
    {
        await using var ctx = TestContextFactory.Create<Ctx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        for (uint i = 1; i <= 1000; i++)
        {
            ctx.Items.Add(new Item { Id = i, Value = (int)i });
        }
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
    }

    public sealed class Item
    {
        public uint Id { get; set; }
        public int Value { get; set; }
    }

    public sealed class Ctx(DbContextOptions<Ctx> o) : DbContext(o)
    {
        public DbSet<Item> Items => Set<Item>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Item>(e =>
            {
                e.ToTable("SampleOffsetLeak_Items");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.HasSampleBy(nameof(Item.Id));
            });
    }
}
