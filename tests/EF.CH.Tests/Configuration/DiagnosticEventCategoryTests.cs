using System.Diagnostics;
using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Testcontainers.ClickHouse;
using Xunit;

namespace EF.CH.Tests.Configuration;

/// <summary>
/// Pins the *specific* EF Core diagnostic event names that fire through the
/// EF.CH provider for command execution. The existing
/// <see cref="DiagnosticsEventEmissionTests"/> only asserts that *some*
/// <c>Microsoft.EntityFrameworkCore</c> event fires — silently renaming an
/// event ID would not break it. This file pins
/// <c>CommandExecuting</c>, <c>CommandExecuted</c>, and <c>CommandError</c>
/// individually so a future EF Core upgrade that renames any of them surfaces
/// as a test failure rather than as silently broken downstream consumers.
///
/// EF.CH does not define its own diagnostic event IDs
/// (<c>ClickHouseLoggingDefinitions</c> is an empty extension of
/// <c>RelationalLoggingDefinitions</c>), so we can only pin EF Core's
/// standard relational diagnostics. Bulk-insert / view-refresh / migration
/// hooks the audit calls out are exposed as user callbacks
/// (<c>OnBatchCompleted</c>, <c>OnCallbackException</c>, etc.) rather than
/// diagnostic events — those are covered by
/// <see cref="EF.CH.Tests.BulkInsert.BulkInsertCallbackResilienceTests"/>
/// and similar callback-specific tests.
/// </summary>
public class DiagnosticEventCategoryTests : IAsyncLifetime
{
    private const string CommandExecuting =
        "Microsoft.EntityFrameworkCore.Database.Command.CommandExecuting";
    private const string CommandExecuted =
        "Microsoft.EntityFrameworkCore.Database.Command.CommandExecuted";
    private const string CommandError =
        "Microsoft.EntityFrameworkCore.Database.Command.CommandError";

    private readonly ClickHouseContainer _container = new ClickHouseBuilder()
        .WithImage("clickhouse/clickhouse-server:25.6")
        .Build();

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    [Fact]
    public async Task SuccessfulQuery_FiresCommandExecutingAndExecuted()
    {
        var seen = new List<string>();
        using var subscription = DiagnosticListener.AllListeners.Subscribe(
            new Observer(seen));

        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();
        _ = await ctx.Items.ToListAsync();

        Assert.Contains(CommandExecuting, seen);
        Assert.Contains(CommandExecuted, seen);
        Assert.DoesNotContain(CommandError, seen);
    }

    [Fact]
    public async Task FailedQuery_FiresCommandError()
    {
        var seen = new List<string>();
        using var subscription = DiagnosticListener.AllListeners.Subscribe(
            new Observer(seen));

        await using var ctx = Create();
        await ctx.Database.EnsureCreatedAsync();

        // Run a raw SQL that will fail server-side. EF Core's command diagnostics
        // fire for raw-SQL execution paths too, so this exercises the error
        // branch without us having to fake a bad LINQ query.
        await Assert.ThrowsAnyAsync<Exception>(() =>
            ctx.Database.ExecuteSqlRawAsync("SELECT this_column_does_not_exist FROM nonexistent_table"));

        Assert.Contains(CommandError, seen);
    }

    private DiagItemCtx Create()
    {
        var options = new DbContextOptionsBuilder<DiagItemCtx>()
            .UseClickHouse(_container.GetConnectionString())
            .Options;
        return new DiagItemCtx(options);
    }

    public sealed class DiagItem
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class DiagItemCtx(DbContextOptions<DiagItemCtx> o) : DbContext(o)
    {
        public DbSet<DiagItem> Items => Set<DiagItem>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DiagItem>(e =>
            {
                e.ToTable("diag_event_items");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    private sealed class Observer : IObserver<DiagnosticListener>
    {
        private readonly List<string> _events;
        public Observer(List<string> events) => _events = events;
        public void OnCompleted() { }
        public void OnError(Exception error) { }
        public void OnNext(DiagnosticListener value)
        {
            if (value.Name.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.Ordinal))
                value.Subscribe(new EventObserver(_events));
        }

        private sealed class EventObserver : IObserver<KeyValuePair<string, object?>>
        {
            private readonly List<string> _events;
            public EventObserver(List<string> events) => _events = events;
            public void OnCompleted() { }
            public void OnError(Exception error) { }
            public void OnNext(KeyValuePair<string, object?> value)
            {
                lock (_events) _events.Add(value.Key);
            }
        }
    }
}
