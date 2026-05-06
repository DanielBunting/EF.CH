# Changelog

All notable changes to **EF.CH** are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
versions track the major version of EF Core (so 10.x ships against EF Core 10.x).

## [10.1.0]

This is a **breaking-change minor release** that lands a coordinated cleanup of
the public API. EF Core 10 is still the runtime target — only the EF.CH-specific
surface has moved. See [Migration from 10.0.x](#migration-from-100x) below for
a step-by-step upgrade.

### Breaking changes

#### CTE
- `AsCte("name")` is renamed to `AsSingleCte("name")`. The bare `AsCte` name is
  now reserved for a future multi-CTE implementation; the current
  pipeline only supports a single CTE per query and the new spelling makes that
  explicit. Calling `AsSingleCte` twice now throws fast (regression-locked by
  `AsSingleCte_MultipleCallsThrows`).

#### LimitBy
- Argument order swapped to `(keySelector, limit)` so the key-selector comes
  first, matching every other LINQ verb.
- The `(offset, limit, keySelector)` overload is removed; compose
  `.LimitBy(key, limit).Skip(offset)` instead. (See **Known limitations** —
  `Skip` after `LimitBy` lands as a global skip, not per-group.)

#### MergeTree engine builders
- `UseReplacingMergeTree`, `UseCollapsingMergeTree`, and
  `UseVersionedCollapsingMergeTree` now take only the ORDER BY expression and
  return a typed builder. The version / sign / is-deleted columns are attached
  fluently:
  ```csharp
  // Before
  entity.UseReplacingMergeTree(x => x.Version, x => x.IsDeleted, x => new { x.Id });

  // After
  entity.UseReplacingMergeTree(x => new { x.Id })
        .WithVersion(x => x.Version)
        .WithIsDeleted(x => x.IsDeleted);
  ```
- The string-array overloads (`UseReplacingMergeTree("Version", "Id")`) are
  unchanged.
- Generated DDL is byte-identical.

#### Bulk insert async mode
- `WithAsyncInsert(wait: true)` is replaced by chaining `WaitForCompletion()`:
  ```csharp
  // Before
  options.WithAsyncInsert(wait: true);

  // After
  options.WithAsyncInsert().WaitForCompletion();
  ```
- `WithAsyncInsert()` (no arg) is unchanged.
- `ClickHouseBulkInsertOptions.UseAsyncInsert` and `WaitForAsyncInsert` are
  demoted to internal read-only properties — go through the fluent methods.

#### Parameterized views (runtime API)
- `CreateParameterizedViewAsync` no longer takes an `ifNotExists` parameter;
  it always emits `CREATE VIEW IF NOT EXISTS` (idempotent by default).
- `DropParameterizedViewAsync(name)` now **throws** if the view does not exist.
  Use the new `DropParameterizedViewIfExistsAsync(name)` to preserve the
  previous silent-on-missing semantics.
- Same split applied to `DropViewAsync` / `DropViewIfExistsAsync`.
- Same idempotency rule applied to `EnsureParameterizedViewsAsync`,
  `EnsureParameterizedViewAsync<T>`, `EnsureViewsAsync`, `EnsureViewAsync<T>`,
  `CreateViewAsync` (the `orReplace` flag stays).

The migration-builder API (`migrationBuilder.CreateParameterizedView(...)`,
`DropParameterizedView(..., ifExists:)`) keeps its `ifExists` parameter — only
the runtime `DatabaseFacade` extensions changed.

#### Dictionary query API
- `dict.Get`, `dict.GetOrDefault`, `dict.ContainsKey` now live on
  `ClickHouseDictionary<TDictionary, TKey>`, not as extensions on the entity
  type. Expose an accessor on your DbContext:
  ```csharp
  public class MyContext : DbContext
  {
      public ClickHouseDictionary<CountryLookup, int> CountryLookup => new(this);
  }
  ```
  Then call `context.CountryLookup.Get(...)` inside a LINQ projection.
- The `AsDictionary<>()` model configuration is unchanged.

#### Distributed engine sharding key
- `WithShardingKey(string)` is renamed to `WithShardingKeyExpression(string)`
  to make the raw-SQL semantics explicit.
- `WithShardingKey<TProperty>(Expression<Func<T, TProperty>>)` now throws
  `ArgumentException` for anything that isn't direct property access (e.g.
  function calls, binary ops, captured-variable casts). Use
  `WithShardingKeyExpression` for those cases.

#### Codecs
- The raw-string `HasCodec(string)` overload is removed. Use the lambda form:
  `HasCodec(c => c.ZSTD(3))`.
- Convenience methods `HasTimestampCodec`, `HasSequentialCodec`,
  `HasFloatCodec`, `HasHighCompressionCodec`, `HasIntegerCodec`, and
  `HasNoCompression` are removed — express them via the lambda chain.
- `c.ZSTD()` / `c.ZSTD(int)` and `c.FPC()` / `c.FPC(int)` are now distinct
  overloads: the no-arg form emits the bare codec name; the explicit form
  always emits the level (preserving `"ZSTD(1)"` / `"FPC(12)"` literals).

#### Partition granularity
- `HasPartitionByMonth`, `HasPartitionByDay`, `HasPartitionByYear` are removed.
  Use the granularity enum: `entity.HasPartitionBy(x => x.Date, PartitionGranularity.Month)`.
- `PartitionGranularity` adds `Hour`, `Week`, and `Quarter` (which use
  `toStartOfHour/Week/Quarter`) on top of the existing day/month/year.

#### Settings
- `IQueryable.WithSettings(IDictionary<string, object>)` is removed; chain
  `.WithSetting(name, value)` calls instead.

#### Materialized views (full redesign)
- The legacy `AsMaterializedView*` family on `EntityTypeBuilder` is removed.
  Configure MVs via the new `modelBuilder.MaterializedView<TTarget>()` builder:
  ```csharp
  modelBuilder.MaterializedView<DailySummary>()
      .From<RawEvent>(events => events
          .GroupBy(e => e.EventDate)
          .Select(g => new DailySummary { Date = g.Key, Count = g.Count() }))
      .Populate();
  ```
- `CreateRefreshableMaterializedViewAsync<T>` is folded into
  `CreateMaterializedViewAsync<T>(Action<CreateMaterializedViewOptions>?)` —
  refreshable vs. standard is dispatched off the model annotation.
- `CreateMaterializedViewAsync<T>(bool populate)` is replaced by
  `CreateMaterializedViewAsync<T>(o => o.WithPopulate())`.
- `RefreshableMaterializedViewBuilder.Append(bool)` and `.Empty(bool)` drop
  the bool argument — call `.Append()` / `.Empty()` (omission means off).

#### Window functions
- The no-arg builder form (`Window.RowNumber().…Build()`) is removed; use the
  lambda form: `Window.RowNumber(w => w.PartitionBy(...).OrderBy(...))`.

#### OptimizeTable
- The 9 `OptimizeTableFinalAsync` / `OptimizeTablePartitionAsync` /
  `OptimizeTablePartitionFinalAsync` overloads collapse to two:
  `OptimizeTableAsync<T>(Action<OptimizeTableOptions>?)` and the string-name
  variant. FINAL / PARTITION / DEDUPLICATE move onto the options builder.

#### Removed verb aliases
- `UpsertRangeAsync` removed — use `BulkInsertAsync`.
- `ExecuteInsertFromQueryAsync` (target-pull form) removed — use
  `InsertIntoAsync` (source-push form).

### Added

- **Engine fluent builders.** `ReplacingMergeTreeBuilder`,
  `CollapsingMergeTreeBuilder`, `VersionedCollapsingMergeTreeBuilder`, plus
  passthrough shells for `Summing` and `Aggregating`. Each chains
  `.WithVersion` / `.WithSign` / `.WithIsDeleted` / `.WithCluster` /
  `.WithReplication` and converts implicitly back to `EntityTypeBuilder<T>`
  (or `.And()` for the explicit escape).
- **KeeperMap engine** support: `entity.UseKeeperMapEngine("/path", x => x.Key)`.
- **Replicated MergeTree fluent API**: `.WithReplication("/zk/path", "{replica}")`
  on any `Use*MergeTree` builder emits the matching `Replicated*` engine.
- **Aggregate helpers as `IGrouping` extensions.** `g.CountIf(predicate)`,
  `g.SumIf(...)`, `g.AvgIf`, `g.MinIf`, `g.MaxIf`, plus typed-return
  `CountUInt64` / `SumUInt64`. Translates outside materialised views too
  (runtime LINQ pipeline wired in).
- **Aggregate-state combinators.** `CountState`, `CountMergeState`,
  `CountStateIf`, and friends for materialised-view chaining.
- **`ArrayJoinBuilder`** chain for up to 5 arrays:
  `q.ArrayJoin().Of(e => e.Tags1).Of(e => e.Tags2).Select(...)`.
- **`ClickHouseInterval`** gains `Nanoseconds`, `Microseconds`, `Milliseconds`
  factories and matching `ClickHouseIntervalUnit` enum values.
- **`HasDefaultForNull` safety net.** New `IReadOnlyProperty.GetDefaultForNullValue()`
  accessor, an `(object value)` override overload with runtime CLR-type
  validation, and a `DefaultForNullValidationConvention` that throws when the
  feature is combined with `ValueGenerated*`.
- **Transaction warnings.** `ClickHouseRelationalConnection` now logs a
  one-time warning per connection on `BeginTransaction*` so callers porting
  from SQL Server / PostgreSQL learn that transactions are no-ops.
- **Parameterized view safe-drop**: `DropParameterizedViewIfExistsAsync` and
  `DropViewIfExistsAsync`.
- **`AsSingleCte` regression test** locking the throw-on-second-call contract.
- **System-test coverage** for cluster DDL propagation, materialized view
  state-combinators, distributed sharding, and parameterized-view round-trips.

### Changed

- All `Create*` / `Ensure*` runtime view methods are idempotent by default
  (always emit `IF NOT EXISTS`).
- `MaterializedViewSqlTranslator` now exposes multi-arity `Translate`
  overloads and is marked `internal`.
- Migration ordering accounts for materialized-view joined-source dependencies
  (multi-source MVs land after every joined source).
- `ClickHouseNoOpTransaction.Commit` / `Rollback` stay silent after the first
  warning to avoid log noise.
- `OptimizeTableOptions.WithDeduplicate` validates each column entry at
  configuration time (used to silently produce malformed SQL).

### Fixed

- Logging-IDs collision in `ClickHouseLoggingDefinitions` (Db/simplify codebase).
- MV translator unwraps `TargetInvocationException` so unsupported-LINQ-operator
  errors surface with their original type and message.
- Test infra: `ClickHouseRelationalCommandBuilderFactory` parameter-binding
  edge case for nullable types.

### Removed

- `AsCte` (renamed; reserved for future multi-CTE).
- `LimitBy(offset, limit, keySelector)` overload.
- `WithAsyncInsert(bool wait)` overload.
- `UseReplacingMergeTree(versionExpr, orderByExpr)` and equivalents for
  Collapsing / VersionedCollapsing.
- `ifNotExists` / `ifExists` parameters on the `DatabaseFacade` runtime view
  extensions.
- `HasCodec(string)`; `HasTimestampCodec`, `HasSequentialCodec`,
  `HasFloatCodec`, `HasHighCompressionCodec`, `HasIntegerCodec`,
  `HasNoCompression`.
- `HasPartitionByMonth`, `HasPartitionByDay`, `HasPartitionByYear`.
- `WithSettings(IDictionary)`.
- Window-builder no-arg form (`Window.RowNumber()` without a lambda).
- `OptimizeTableFinalAsync`, `OptimizeTablePartitionAsync`,
  `OptimizeTablePartitionFinalAsync` (all 6 variants — folded into
  `OptimizeTableAsync` + options builder).
- `UpsertRangeAsync`, `ExecuteInsertFromQueryAsync`.
- `CreateRefreshableMaterializedViewAsync<T>` (folded into
  `CreateMaterializedViewAsync`).
- `CreateMaterializedViewAsync<T>(bool populate)` (use options builder).
- Legacy `AsMaterializedView*` family on `EntityTypeBuilder`.
- `RefreshableMaterializedViewBuilder` (replaced by `MaterializedView<>` builder).

### Known limitations

- `Skip(n)` after `.LimitBy(...)` is rejected by EF Core's
  `NavigationExpandingExpressionVisitor`; the legacy per-group offset shape is
  not currently re-expressible. Two integration tests are skipped pending a
  future redesign.

---

### Migration from 10.0.x

Most call-site changes are mechanical find-and-replace.

| 10.0.x | 10.1.0 |
| --- | --- |
| `q.AsCte("name")` | `q.AsSingleCte("name")` |
| `q.LimitBy(5, x => x.Cat)` | `q.LimitBy(x => x.Cat, 5)` |
| `q.LimitBy(5, 5, x => x.U)` | `q.LimitBy(x => x.U, 5).Skip(5)` (caveat above) |
| `options.WithAsyncInsert(wait: true)` | `options.WithAsyncInsert().WaitForCompletion()` |
| `entity.UseReplacingMergeTree(x => x.V, x => new { x.Id })` | `entity.UseReplacingMergeTree(x => new { x.Id }).WithVersion(x => x.V)` |
| `entity.UseCollapsingMergeTree(x => x.S, x => new { x.U })` | `entity.UseCollapsingMergeTree(x => new { x.U }).WithSign(x => x.S)` |
| `entity.UseVersionedCollapsingMergeTree(s, v, key)` | `entity.UseVersionedCollapsingMergeTree(key).WithSign(s).WithVersion(v)` |
| `db.Database.CreateParameterizedViewAsync(name, sql, ifNotExists: true)` | `db.Database.CreateParameterizedViewAsync(name, sql)` |
| `db.Database.DropParameterizedViewAsync(name)` (silent on missing) | `db.Database.DropParameterizedViewIfExistsAsync(name)` |
| `context.Set<CountryLookup>().Select(d => d.Get<string>(k, x => x.Name))` | `context.CountryLookup.Get(k, x => x.Name)` (where `CountryLookup` is a `ClickHouseDictionary<,>` accessor on the DbContext) |
| `entity.HasPartitionByMonth(x => x.Date)` | `entity.HasPartitionBy(x => x.Date, PartitionGranularity.Month)` |
| `entity.HasCodec("ZSTD(3)")` | `entity.HasCodec(c => c.ZSTD(3))` |
| `entity.HasTimestampCodec()` | `entity.HasCodec(c => c.Delta().LZ4())` (or whichever chain you used) |
| `entity.WithShardingKey("cityHash64(Id)")` | `entity.WithShardingKeyExpression("cityHash64(Id)")` |
| `q.WithSettings(new Dictionary<…> { ["k"] = "v" })` | `q.WithSetting("k", "v")` |
| `q.UpsertRangeAsync(items)` | `q.BulkInsertAsync(items)` |
| `db.OptimizeTableFinalAsync<T>()` | `db.OptimizeTableAsync<T>(o => o.Final())` |
| `db.CreateMaterializedViewAsync<T>(populate: true)` | `db.CreateMaterializedViewAsync<T>(o => o.WithPopulate())` |
| `db.CreateRefreshableMaterializedViewAsync<T>(...)` | `db.CreateMaterializedViewAsync<T>(...)` (refreshable dispatch is automatic) |
| `entity.AsMaterializedView<TView, TSource>(query)` | `modelBuilder.MaterializedView<TView>().From<TSource>(query)` |
| `Window.RowNumber().PartitionBy(...).Build()` | `Window.RowNumber(w => w.PartitionBy(...))` |

Run `dotnet build` after the swaps — the renames produce hard compile errors,
not silent behavioural changes, so the compiler will walk you through every
call site.

## [10.0.4] — 2026-03-29

Patch release — see the [GitHub Releases](https://github.com/DanielBunting/EF.CH/releases)
page for details on 10.0.x and earlier.
