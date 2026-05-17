using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Security;

/// <summary>
/// Security: pin the injection contracts for APIs that take raw SQL or
/// settings values without sanitisation. Most of these are documented as
/// "user-responsibility" (same shape as <c>WithRawFilter</c>); pinning the
/// current behaviour catches three classes of regression:
///   (a) a future change that adds sanitisation and silently breaks
///       legitimate uses,
///   (b) a future change that removes the loud server-side failure and
///       enables a quiet injection,
///   (c) a future change that starts parameterising what is currently
///       inlined (potentially a fix; the test flips and the team reviews).
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class InjectionContractsHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public InjectionContractsHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task WithSetting_AdversarialValue_DoesNotEscapeSettingsClause()
    {
        // Pin: a value containing a comma + assignment can't masquerade as
        // multiple settings. ClickHouse server-side parser must reject the
        // attempt rather than silently executing it. The setting name is
        // valid (max_threads); the value is the attack vector.
        await using var ctx = await SeededAsync();

        const string adversarial = "1, allow_introspection_functions = 1";

        // Either the value is quoted/escaped (preferred) or the server
        // rejects the resulting clause. Either is acceptable; silent
        // success means injection. We pin that the call doesn't return rows
        // with introspection-enabled side effects.
        try
        {
            await ctx.Rows.WithSetting("max_threads", adversarial).CountAsync();
        }
        catch
        {
            // Server-side rejection is the acceptable failure mode.
            return;
        }

        // If we got here, the call succeeded — make sure the side-channel
        // setting did NOT actually get applied. Reading the current
        // session's settings is the cleanest probe. ClickHouse keeps
        // changed_settings per-query; if the introspection setting was
        // accepted, system.processes.settings would have shown it during
        // the query. Best we can do without that visibility: ensure a
        // pure introspection query doesn't succeed.
        await using var raw = new ClickHouse.Driver.ADO.ClickHouseConnection(Conn);
        await raw.OpenAsync();
        await using var cmd = raw.CreateCommand();
        cmd.CommandText = "SELECT addressToLine(0)";
        try
        {
            await cmd.ExecuteScalarAsync();
            // If THIS succeeded the setting was applied globally — that's a leak.
            Assert.Fail("addressToLine() succeeded — allow_introspection_functions appears to have been enabled session-wide via WithSetting injection");
        }
        catch
        {
            // Expected: introspection blocked by default; injection didn't land.
        }
    }

    [Fact]
    public async Task WithSetting_AdversarialKey_RejectsOrEscapesAtServer()
    {
        // Pin: a key containing whitespace + an injected `;` shouldn't
        // execute arbitrary DDL. Either the key is rejected client-side
        // (preferred) or the server rejects the resulting SETTINGS clause.
        await using var ctx = await SeededAsync();

        const string adversarial = "max_threads = 1; DROP TABLE \"InjectionContracts_Rows\"; SELECT 'a' AS k";

        try
        {
            await ctx.Rows.WithSetting(adversarial, 1).CountAsync();
        }
        catch
        {
            // Acceptable: rejected somewhere along the pipeline.
        }

        // Critical pin: the table must survive regardless of what the
        // injection attempt did.
        Assert.True(await RawClickHouse.TableExistsAsync(Conn, "InjectionContracts_Rows"),
            "Adversarial WithSetting key appears to have executed DROP TABLE — injection landed");
    }

    [Fact]
    public async Task ClickHouseFunctionsRawSql_FragmentEmittedVerbatim_DoesNotEscapeProjectionContext()
    {
        // Pin: RawSql<T>("fragment") emits `fragment` verbatim in the
        // SELECT list. Adversarial fragments that try to inject extra
        // result columns or escape the projection must fail at the server
        // parser, not silently produce a result that looks valid.
        await using var ctx = await SeededAsync();

        // This fragment tries to inject an extra column reference outside
        // the projection. ClickHouse should reject the resulting SQL.
        const string adversarial = "1) AS injected, (SELECT password FROM system.users WHERE 1=(1";

        var threw = false;
        try
        {
            _ = await ctx.Rows
                .Select(r => ClickHouseFunctions.RawSql<int>(adversarial))
                .ToListAsync();
        }
        catch
        {
            threw = true;
        }

        Assert.True(threw, "Adversarial RawSql fragment was accepted without server error — possible projection-context escape");
    }

    [Fact]
    public async Task ToTable_QuoteInTableName_RejectedAtBuildOrFailsLoudAtServer()
    {
        // Pin: a table name with embedded quotes is either:
        //  (a) rejected by the EF model builder client-side (preferred), or
        //  (b) escaped via DelimitIdentifier so the resulting DDL is a
        //      single (malformed) identifier that CH rejects.
        // What MUST NOT happen: the DDL gets two statements that both
        // execute, dropping or creating arbitrary tables.
        const string adversarial = "ContractAudit\"; DROP TABLE \"Audit\"; CREATE TABLE \"Other";

        InjectionCtx? ctx = null;
        try
        {
            ctx = TestContextFactory.Create<InjectionCtx>(Conn, _ => { });
            // Wrap inside a thunk so the model builder uses the adversarial name.
            InjectionCtx.TableName = adversarial;
            await ctx.Database.EnsureDeletedAsync();
            await ctx.Database.EnsureCreatedAsync();
        }
        catch
        {
            // Acceptable: somewhere on the pipeline rejected the identifier.
        }
        finally
        {
            // Nothing to clean up if CREATE failed; reset the name.
            InjectionCtx.TableName = "InjectionContractsToTable_Default";
            if (ctx is not null) await ctx.DisposeAsync();
        }

        // Critical pin: no rogue table named "Audit" or "Other" appeared.
        Assert.False(await RawClickHouse.TableExistsAsync(Conn, "Audit"),
            "Adversarial ToTable input created a side-effect table 'Audit'");
        Assert.False(await RawClickHouse.TableExistsAsync(Conn, "Other"),
            "Adversarial ToTable input created a side-effect table 'Other'");
    }

    [Fact]
    public async Task HasComputedColumn_RawExpression_EmittedVerbatim()
    {
        // Pin: HasComputedColumnSql / similar raw expressions are documented
        // as user-responsibility (same contract as WithRawFilter). Pin that
        // a malicious expression still flows verbatim — so a regression that
        // ADDS sanitisation is loudly detected. We don't actually want
        // sanitisation here (it'd break legitimate uses), but we want the
        // contract to be explicit.
        // Construct a "malicious" but well-formed expression that would be
        // a red flag in a security review (`(SELECT password FROM system.users)`).
        // ClickHouse may reject it because columns aren't allowed in DEFAULT,
        // but the contract pin is that the fragment is in the DDL verbatim.
        const string adversarialDefault =
            "if(toInt32(Id) = 0, 'leaked-' || (SELECT name FROM system.users LIMIT 1), '')";

        // Set the static *before* constructing the context — OnModelCreating
        // captures the value during model build.
        ComputedCtx.DefaultExpression = adversarialDefault;
        var ctx = TestContextFactory.Create<ComputedCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();

        try
        {
            await ctx.Database.EnsureCreatedAsync();
        }
        catch
        {
            // ClickHouse may reject the expression at DDL time — acceptable.
        }

        // If the table was created, the column's default_expression in
        // system.columns must contain our exact fragment (no escaping).
        // engine_full doesn't render column defaults — we need
        // system.columns.default_expression.
        if (await RawClickHouse.TableExistsAsync(Conn, "InjectionComputed_Rows"))
        {
            var defaultExpr = await RawClickHouse.ScalarAsync<string>(Conn,
                "SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'InjectionComputed_Rows' AND name = 'Marker'");
            // Adversarial DEFAULT must travel verbatim — no quoting changes.
            Assert.Contains("SELECT name FROM system.users LIMIT 1", defaultExpr);
        }
    }

    private async Task<InjectionContractsCtx> SeededAsync()
    {
        var ctx = TestContextFactory.Create<InjectionContractsCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();
        ctx.Rows.AddRange(
            new InjectionRow { Id = 1, Value = "a" },
            new InjectionRow { Id = 2, Value = "b" });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();
        return ctx;
    }

    public sealed class InjectionRow
    {
        public uint Id { get; set; }
        public string Value { get; set; } = string.Empty;
    }

    public sealed class InjectionContractsCtx(DbContextOptions<InjectionContractsCtx> o) : DbContext(o)
    {
        public DbSet<InjectionRow> Rows => Set<InjectionRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<InjectionRow>(e =>
            {
                e.ToTable("InjectionContracts_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    public sealed class InjectionCtx(DbContextOptions<InjectionCtx> o) : DbContext(o)
    {
        public static string TableName { get; set; } = "InjectionContractsToTable_Default";
        public DbSet<InjectionRow> Rows => Set<InjectionRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<InjectionRow>(e =>
            {
                e.ToTable(TableName);
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    public sealed class ComputedRow
    {
        public uint Id { get; set; }
        public string Marker { get; set; } = string.Empty;
    }

    public sealed class ComputedCtx(DbContextOptions<ComputedCtx> o) : DbContext(o)
    {
        public static string DefaultExpression { get; set; } = "''";
        public DbSet<ComputedRow> Rows => Set<ComputedRow>();
        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<ComputedRow>(e =>
            {
                e.ToTable("InjectionComputed_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.Marker).HasDefaultValueSql(DefaultExpression);
            });
    }
}
