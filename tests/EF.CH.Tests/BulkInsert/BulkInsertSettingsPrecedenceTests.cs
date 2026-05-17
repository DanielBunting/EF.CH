using EF.CH.BulkInsert;
using EF.CH.Infrastructure;
using Xunit;

namespace EF.CH.Tests.BulkInsert;

/// <summary>
/// Hardening: pin precedence between the typed bulk-insert option setters
/// (<c>WithMaxInsertThreads</c>, <c>WithAsyncInsert</c>, etc.) and the raw
/// <c>WithSetting(name, value)</c> dictionary entries. The user can reach the
/// same ClickHouse setting through both paths and the resulting
/// <c>GetEffectiveSettings</c> dictionary determines what's emitted on the
/// wire — a future change that swaps the merge order would silently change
/// what users get when they mix the two APIs.
/// </summary>
public class BulkInsertSettingsPrecedenceTests
{
    [Fact]
    public void WithSetting_SameKeyTwice_LastValueWins()
    {
        var options = new ClickHouseBulkInsertOptions();
        options.WithSetting("max_threads", 4);
        options.WithSetting("max_threads", 8);

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(8, eff["max_threads"]);
    }

    [Fact]
    public void WithMaxInsertThreads_OverridesPrior_WithSetting_MaxInsertThreads()
    {
        // Pin: GetEffectiveSettings copies the raw Settings dictionary first,
        // then unconditionally writes max_insert_threads from the typed slot.
        // So the typed `WithMaxInsertThreads` wins regardless of call order.
        var options = new ClickHouseBulkInsertOptions();
        options.WithSetting("max_insert_threads", 2);
        options.WithMaxInsertThreads(7);

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(7, eff["max_insert_threads"]);
    }

    [Fact]
    public void WithSetting_AfterWithMaxInsertThreads_StillLosesToTypedSlot()
    {
        // Demonstrates the "last writer wins on the dict, then typed overrides"
        // contract — the *typed* setter wins even when it was called *first*.
        var options = new ClickHouseBulkInsertOptions();
        options.WithMaxInsertThreads(7);
        options.WithSetting("max_insert_threads", 2);

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(7, eff["max_insert_threads"]);
    }

    [Fact]
    public void WithSetting_AsyncInsertKey_OverriddenByWithAsyncInsert()
    {
        // Same precedence shape for the async_insert key: typed setter wins.
        var options = new ClickHouseBulkInsertOptions();
        options.WithSetting("async_insert", 0);
        options.WithAsyncInsert();

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(1, eff["async_insert"]);
    }

    [Fact]
    public void WithSettings_BulkDictionary_MergesIntoSettings()
    {
        // Bulk merge: WithSettings(IDictionary) pushes every entry into the
        // dictionary. Existing entries with same keys are overwritten.
        var options = new ClickHouseBulkInsertOptions();
        options.WithSetting("max_threads", 1);
        options.WithSetting("send_timeout", 10);

        options.WithSettings(new Dictionary<string, object>
        {
            ["max_threads"] = 16,
            ["max_block_size"] = 65536,
        });

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(16, eff["max_threads"]);
        Assert.Equal(10, eff["send_timeout"]);
        Assert.Equal(65536, eff["max_block_size"]);
    }

    [Fact]
    public void TypedSettingForwardsToSameDictionary_AsRawWithSetting()
    {
        // Typed and raw overloads must funnel into the same key in the
        // underlying dictionary. Calling typed `MaxThreads` then raw
        // `"max_threads"` should be the same key — verified by checking that
        // the last write of either form wins under last-writer-wins.
        var options = new ClickHouseBulkInsertOptions();
        options.WithSetting(ClickHouseSettings.MaxThreads, 4);
        options.WithSetting("max_threads", 99);

        var eff = InvokeGetEffectiveSettings(options);
        Assert.Equal(99, eff["max_threads"]);
    }

    /// <summary>
    /// GetEffectiveSettings is internal; reach it via reflection so the test
    /// stays decoupled from any public-visibility change.
    /// </summary>
    private static Dictionary<string, object> InvokeGetEffectiveSettings(ClickHouseBulkInsertOptions options)
    {
        var method = typeof(ClickHouseBulkInsertOptions).GetMethod(
            "GetEffectiveSettings",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        return (Dictionary<string, object>)method.Invoke(options, null)!;
    }
}
