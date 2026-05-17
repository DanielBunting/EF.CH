using EF.CH.Extensions;
using EF.CH.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.Tests.Settings;

/// <summary>
/// Pins the boundary between client-side and server-side validation for
/// <c>WithSetting</c>. Today the provider does no value validation: malformed
/// values, out-of-range numbers, and unknown setting names all pass through to
/// ClickHouse, which rejects them at query execution. Asserting this contract
/// makes a future change that introduces client-side validation explicit.
/// </summary>
public class InvalidSettingRejectionTests
{
    [Fact]
    public void WithSetting_RawOverload_AcceptsAnyValue_AtCallSite()
    {
        // The raw (string, object) overload doesn't constrain TValue. Passing
        // arbitrary types — including an object that has no ClickHouse type —
        // must not throw at construction.
        using var ctx = CreateContext();

        var q1 = ctx.Items.WithSetting("max_threads", "not_a_number");
        var q2 = ctx.Items.WithSetting("unknown_setting_xyz", 42);
        var q3 = ctx.Items.WithSetting("max_threads", new object());

        Assert.NotNull(q1);
        Assert.NotNull(q2);
        Assert.NotNull(q3);
    }

    [Fact]
    public void WithSetting_TypedOverload_AcceptsAnyValueOfMatchingType_AtCallSite()
    {
        // Setting<int> accepts any int — including 0, negative, very large. No
        // bounds-checking happens client-side; ClickHouse owns the validity
        // contract.
        using var ctx = CreateContext();

        var q1 = ctx.Items.WithSetting(ClickHouseSettings.MaxThreads, -5);
        var q2 = ctx.Items.WithSetting(ClickHouseSettings.MaxThreads, int.MaxValue);
        var q3 = ctx.Items.WithSetting(ClickHouseSettings.AsyncInsert, false);

        Assert.NotNull(q1);
        Assert.NotNull(q2);
        Assert.NotNull(q3);
    }

    [Fact]
    public void Setting_Ctor_RejectsNullOrWhitespaceName()
    {
        // Only constraint enforced client-side: setting names cannot be
        // null/whitespace. ArgumentException at construction time.
        Assert.Throws<ArgumentException>(() => Setting.Of<int>(""));
        Assert.Throws<ArgumentException>(() => Setting.Of<int>("   "));
        Assert.Throws<ArgumentNullException>(() => Setting.Of<int>(null!));
    }

    [Fact]
    public void WithSetting_NullSource_Throws()
    {
        // Defensive null-check on source must throw before any deferred work
        // happens. (The provider must not silently swallow null queries.)
        IQueryable<Item> source = null!;
        Assert.Throws<ArgumentNullException>(() =>
            source.WithSetting("max_threads", 4));
    }

    [Fact]
    public void WithSetting_NullSettingName_Throws()
    {
        using var ctx = CreateContext();
        Assert.Throws<ArgumentNullException>(() =>
            ctx.Items.WithSetting(null!, 4));
    }

    [Fact]
    public void WithSetting_EmittedSql_ContainsSettingNameAndValue()
    {
        // Pin the contract that whatever name and value the user passed reaches
        // the SQL untransformed — no escaping, mapping, or alias substitution.
        using var ctx = CreateContext();

        var sql = ctx.Items
            .WithSetting(ClickHouseSettings.MaxThreads, 8)
            .ToQueryString();

        Assert.Contains("max_threads", sql);
        Assert.Contains("8", sql);
    }

    private static SettingsCtx CreateContext()
    {
        var options = new DbContextOptionsBuilder<SettingsCtx>()
            .UseClickHouse("Host=localhost;Database=test")
            .EnableServiceProviderCaching(false)
            .Options;
        return new SettingsCtx(options);
    }

    public sealed class Item
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class SettingsCtx(DbContextOptions<SettingsCtx> o) : DbContext(o)
    {
        public DbSet<Item> Items => Set<Item>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Item>(e =>
            {
                e.ToTable("settings_items");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
