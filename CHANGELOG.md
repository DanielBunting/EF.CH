# Changelog

All notable changes to **EF.CH** are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
versions track the major version of EF Core (so 10.x ships against EF Core 10.x).

## [10.1.1] 

### Fixed

- **Typed-JSON subcolumn projection and filtering.** `HasTypedJson<T>()` is now
  internally consistent: keys are written verbatim from the C# property names
  so they match the PascalCase subcolumn paths emitted by the query translator.
  Before this fix, the default `JsonSerializerOptions` applied
  `JsonNamingPolicy.SnakeCaseLower` on the write path while the translator
  emitted `Metadata."CustomerName"` on the read path — every subcolumn lookup
  returned NULL and every `WHERE` over a JSON subfield matched zero rows.
  Whole-blob round-trip was unaffected and continues to work.

- **`Contains` on enum-array parameters.** `arr.Contains(entity.SomeEnum)` (or
  equivalently `entity.SomeEnum.IsContained(arr)`) no longer throws
  `ArgumentOutOfRangeException : Unknown type: YourEnum (Parameter 'type')` at
  the driver layer. `ClickHouseArrayTypeMapping.CreateParameter` now recurses
  the element type mapping's value converter so an enum array is sent as the
  converter's provider-type array (e.g. `string[]` via `EnumToStringConverter`)
  — the same shape the driver already accepts for a single enum value. The
  parameterised `has(@arr, x)` rewrite (introduced in 10.1.0 to fix
  empty-`IN` cache poisoning) is preserved, so this fix doesn't cost a
  compiled-query cache slot per call site.

- **`HasDefaultExpression(...)` now lets the server's DEFAULT fire.** The
  generic `HasDefaultExpression(string)` method previously set only the DDL
  annotation, leaving `ValueGenerated` at `Never`. When a user added an entity
  without explicitly setting the property, EF Core sent the CLR default in
  the INSERT and the server expression never ran — for `DateTime` columns
  this silently stored ClickHouse's lower-bound clamp (1900-01-01) instead of
  the `now()` value the user intended. The fix pairs `.ValueGeneratedOnAdd()`
  inside `HasDefaultExpression`, matching the existing identifier helpers
  (`HasUuidV4Default`, `HasUuidV7Default`, `HasUlidDefault`,
  `HasSerialIDDefault`, `HasSnowflakeIDDefault`) that already chained both.
  Users supplying an explicit value still get their value inserted — `OnAdd`
  only skips the column when it's at the CLR default at SaveChanges time.

- **`DateOnly` round-trip on `Date` and `Date32` columns.** Reading a `DateOnly`
  property previously threw `InvalidCastException: Unable to cast object of type
  'System.DateTime' to type 'System.DateOnly'` because `ClickHouse.Driver` returns
  `DateTime` from `GetFieldValue<DateTime>` for both column types, and EF Core's
  reader was being handed the property's CLR type (`DateOnly`) without a converter
  to bridge the two. Both `ClickHouseDateTypeMapping` and
  `ClickHouseDate32TypeMapping` now carry a `ValueConverter<DateOnly, DateTime>`
  that turns the wire `DateTime` into the `DateOnly` the property exposes — and
  back on write. Mid-range dates, boundary dates (`1970-01-01`, `2149-01-01`),
  ORDER BY, and WHERE all round-trip correctly.

- **Raw SQL with parameters now works for `FromSqlRaw`, `FromSqlInterpolated`,
  `FromSql`, `ExecuteSqlRaw`, and `ExecuteSqlInterpolated`.** Previously these
  paths emitted SQL like `WHERE Name = p0` (bare parameter name) which ClickHouse
  rejected with `Code: 47. DB::Exception: Unknown expression or function
  identifier 'p0' (UNKNOWN_IDENTIFIER)`. EF Core's `RelationalCommandResolver`
  has no slot for parameter type information at the substitution site, and
  ClickHouse requires `{name:Type}` (the type is mandatory and embedded in the
  placeholder).

  Fix: a new always-on `ClickHouseFromSqlPlaceholderInterceptor`
  (`IDbCommandInterceptor`) walks each command's SQL just before execution and
  rewrites bare parameter-name identifiers into the typed form using each
  parameter's `ClickHouseDbParameter.QueryForm`. The walker is quote-, comment-,
  and delimited-identifier-aware (string literals containing `p0`, columns
  named `p0`, and SQL comments mentioning `p0` are not rewritten) and
  idempotent on already-typed placeholders (so regular LINQ — which already
  emits `{p0:Type}` via the SQL generator — passes through untouched).

  The fix is transparent: no public API change, no migration required. Existing
  `FromSqlRaw`/`ExecuteSqlRaw` call sites that previously failed now succeed
  with their parameters correctly bound through the wire protocol — no string
  concatenation, no injection vector. Adversarial input containing single
  quotes, semicolons, or `DROP TABLE` payloads is treated as a value and
  returns zero matching rows.

- **`AverageAsync` over `Nullable<T>` columns no longer throws.** Previously,
  averaging a nullable numeric column (`int?`, `long?`, `short?`, `byte?`,
  `decimal?`, `float?`) raised `ClickHouseServerException Code: 349.
  DB::Exception: Cannot convert NULL value to non-Nullable type` because the
  emitted SQL contained `CAST(col, 'Float64')` (non-nullable target), which CH
  25.6 rejects on any NULL row in the column. Three coordinated changes:

  1. **`ClickHouseAggregateMethodTranslator.TranslateAverage`** no longer wraps
     the aggregate argument in `Convert(arg, double)` for integer types — CH's
     `avgOrNull(numeric)` already returns `Nullable(Float64)` regardless of input
     type, so the cast was redundant *and* unsafe (the type check matched
     nullable columns because EF Core's `ColumnExpression.Type` is the
     underlying CLR type with nullability tracked on `IsNullable`).
  2. **`ClickHouseSqlNullabilityProcessor`** gains a `VisitSqlUnary` override
     that catches *any* `Convert(nullable_operand, non_nullable_target)` shape
     (including EF Core's framework-injected widening Converts for
     `short` → `int`, `byte` → `int`, etc.) and rewrites the target store type
     to `Nullable(target)`. This is a defensive belt-and-braces so future
     translators that introduce a Convert don't reintroduce the bug.
  3. **Decimal and Single (float) result types** now receive a SQL-side
     `CAST(avgOrNull(...), 'Nullable(Decimal(P,S))')` / `'Nullable(Float32)'`
     so the wire-level `Float64` that CH always returns from `avg` is coerced
     back to the type the .NET signature expects — eliminating the
     `InvalidCastException: Unable to cast object of type 'System.Double' to
     type 'System.Decimal'` materialisation failure.

  All 15 tests across `NullableAggregateHardeningTests` and
  `NullableAggregateTypeMatrixHardeningTests` now pass, including the
  scalar-correlated-subquery shapes. A new `NullableAggregateAverageHardeningTests`
  file pins the edge cases (empty group, all-NULL group, GroupBy + Average,
  explicit `(double?)x` widening selector, second-invocation cache reuse,
  no-regression on non-nullable averages).

- **`Math.Min` and `Math.Max` now translate server-side everywhere.** Previously
  `Where(r => Math.Max(r.A, r.B) >= 10)` threw `"The LINQ expression … could not
  be translated."`, and the matching `Select(r => Math.Min(r.A, r.B))` *appeared*
  to work but was silently falling back to **client-side evaluation** (the
  emitted SQL was `SELECT A, B FROM rows`, with the comparison computed in .NET
  memory after the full result set was pulled — a quiet performance trap on any
  non-trivial table).

  Root cause: EF Core 10's base `RelationalSqlTranslatingExpressionVisitor.VisitMethodCall`
  does not dispatch `Math.Min`/`Math.Max` to method-call translator providers
  (it returns `NotTranslatedExpressionType`). Select contexts silently fall back
  to client evaluation; Where contexts have no such fallback and hard-fail.

  Fix: `ClickHouseSqlTranslatingExpressionVisitor.VisitMethodCall` now intercepts
  `Math.Min(a, b)` / `Math.Max(a, b)` before delegating to the base visitor and
  emits ClickHouse `least(a, b)` / `greatest(a, b)` directly via the SQL
  expression factory. Works for all numeric overloads (int, long, double,
  Nullable&lt;T&gt;), in all contexts (`Where`, `Select`, `OrderBy`, `GroupBy`
  key, nested), with arbitrary sub-expressions (`Math.Min(r.A + 1, r.B * 2)`),
  and column-and-literal combinations (`Math.Min(r.A, 5)`).

  Caveat for users upgrading from earlier releases: any existing query that used
  `Math.Min`/`Math.Max` in a projection was previously running client-side. After
  this release the same query runs server-side, which means dramatically less
  data is pulled from ClickHouse — same answer, far better performance.

- **`Contains` over `DateTime[]`, `DateTimeOffset[]`, and `Nullable<T>[]` now works.**
  Previously, `WHERE ats.Contains(r.At)` over a `DateTime[]` failed at the driver
  with `CANNOT_READ_ARRAY_FROM_TEXT` (the driver formatted each `DateTime` with
  7-digit fractional precision but the column is `DateTime64(3)`), and over a
  `Nullable<int>[]` failed with `NO_COMMON_TYPE` (the driver marshalled the .NET
  `Nullable<T>` struct verbatim as `Tuple(HasValue Bool, Value T)` instead of CH's
  native `Nullable(T)`). `ClickHouseSqlNullabilityProcessor.VisitIn` now inline-expands
  these element types into a typed `has(CAST([…], 'Array(T)'), x)` constant. The
  type mapping handles per-element serialisation (NULL-aware nullables, 3-digit
  precision DateTime literals), and the explicit `CAST` locks in the array element
  type so CH doesn't infer `Array(String)` from the quoted DateTime literals.

  Compiled-query caching is disabled for queries with these element types (via
  `ParametersDecorator.GetAndDisableCaching()`) — acceptable trade-off given how
  rare these IN-clause shapes are; the broader query infrastructure still caches
  everything else normally.

- **`Nullable<T>` element types no longer accidentally map to `Nested` columns.**
  `ClickHouseNestedTypeMapping.IsSuitableForNested` now explicitly excludes
  `Nullable<T>` — previously the Nested mapping's property scanner would see the
  struct's `HasValue` / `Value` properties and treat e.g. `int?[]` as
  `Nested(HasValue Bool, Value Int32)`. Surfaced during F35b investigation but
  affects any code path that resolves a type mapping for `Nullable<T>[]` or
  `List<Nullable<T>>`.

- **`FindArrayMapping` preserves `Nullable(T)` element types.** EF Core's
  `RelationalTypeMappingInfo(Type)` constructor unwraps `Nullable<>` internally,
  so calling `FindMapping(typeof(int?))` returned the bare `Int32` mapping with
  `StoreType="Int32"`. `ClickHouseTypeMappingSource.FindArrayMapping` now
  re-wraps the element mapping with `Nullable(…)` when the element CLR type is
  `Nullable<T>`. This means `int?[]` correctly maps to `Array(Nullable(Int32))`
  end-to-end (DDL, parameter binding, and the inline-expansion path above).

- **`FindTupleMapping` preserves `Nullable(T)` element types.** Same root cause
  and same fix shape as `FindArrayMapping` above: a `ValueTuple<int?, string>`
  column was emitting as `Tuple(Int32, String)` in the DDL, dropping the
  `Nullable<>` wrapper on the first element. `ClickHouseTypeMappingSource.FindTupleMapping`
  now re-wraps each element mapping with `Nullable(…)` when the element CLR
  type is `Nullable<T>`. `(int?, string)` correctly emits as
  `Tuple(Nullable(Int32), String)` so NULL element values round-trip. Lower
  impact than the array bug since tuple-typed columns are rarer in CH
  workloads, but structurally identical.

- **`Sum()` over `Nullable<decimal>` preserves source-column precision.**
  `ClickHouseAggregateMethodTranslator.AdaptSumOrNullToReturnType` used a
  hardcoded `Nullable(Decimal128(9))` cast target *and* the function-call CAST
  form, which doesn't attach the cast target's TypeMapping to the resulting
  SqlExpression. For a `Sum(r => r.NullableDecimal)` over a `Nullable(Decimal(20, 12))`
  column the wire value was the correct `0.703703580` (CH's scale-9 truncation)
  but EF Core's shaper fell back to the default decimal mapping (Decimal(18, 4))
  and materialised the value as `0.7037` — 8 fractional digits silently lost.
  Fix mirrors the existing `TranslateAverage` precision-preservation: read the
  source column's Decimal store type, and emit via `Convert(...)` so the
  StoreType (and scale) flow down to the shaper. Also fixed the SumIf-combinator
  path which wasn't passing its selector to `AdaptSumOrNullToReturnType` and so
  silently lost precision the same way. A new `NullableSumTypeMatrixHardeningTests`
  file pins Sum across the nullable numeric matrix (parallel to the existing
  Average matrix) — including the high-scale-decimal case that exposed the bug.

- **`HasColumnType("DateTime")` is no longer silently upsized to `DateTime64(3)`.**
  The provider's `StoreTypeMappings` registered `Date`, `Date32`, and `Time`
  but had no entry for bare `DateTime` — so user-supplied `HasColumnType("DateTime")`
  fell through to the default `DateTime` CLR mapping, which emits `DateTime64(3)`.
  The two types have different ranges (1970-2106 vs 1900-2299), different
  storage sizes (4 vs 8 bytes), and different precisions (seconds vs sub-second).
  A new `ClickHouseDateTimeSecondsTypeMapping` is registered for `"DateTime"`
  (and `"DateTime('TimeZone')"`) so the user's declared store type round-trips
  verbatim. `DefaultKindHardeningTests.NoExplicitDefault_NullDateTime_RoundTrips…`
  was updated to assert the correct clamp boundary of 1970-01-01 instead of the
  previously-pinned 1900-01-01 (which was a side-effect of the silent upsize).

- **`Contains()` over `DateOnly[]` / `TimeOnly[]` now executes server-side.**
  The driver formatted date elements without quotes (`[2026-01-02,2026-01-04]`),
  which ClickHouse's `Array(Date)` parameter parser rejects with
  `CANNOT_PARSE_INPUT_ASSERTION_FAILED`. Extended `ClickHouseSqlNullabilityProcessor`'s
  inline-array-expansion list (which already covered `DateTime`, `DateTimeOffset`,
  and `Nullable<T>`) to include `DateOnly` and `TimeOnly`, so the array is emitted
  as a typed `CAST([…], 'Array(Date)')` constant using the type mapping's quoted
  literal format. A new `CoverageGapHardeningTests` file pins `DateOnly[]`
  Contains, range comparisons, ORDER BY, and GroupBy.

### Documented behaviour

- **Async enumeration vs. `DbContext` disposal.** ClickHouse.Driver is HTTP-based
  and buffers each query's full result set client-side. Unlike socket-bound
  drivers (SQL Server, Npgsql), disposing a `DbContext` while an `IAsyncEnumerator`
  is in flight does **not** invalidate the enumerator — the buffered rows
  continue to drain until the underlying queue is exhausted, then `MoveNextAsync`
  returns `false` at end-of-stream. No exception is thrown; no resource leaks
  (the connection-pool slot is released on dispose, and there is no server-side
  cursor to close).

  For deterministic teardown, dispose the enumerator before (or alongside) the
  context — `await using` both, or call `enumerator.DisposeAsync()` explicitly.
  This is a recommendation, not a requirement.

- **`Count()` overflows past 2.1B rows.** `Queryable.Count()` emits
  `toInt32(count())` to match .NET's `int` signature. For tables larger than
  `int.MaxValue` (≈2.1B rows) the narrowing cast silently wraps to a meaningless
  small or negative number. Documented in `docs/limitations.md` under a new
  "`Count()` Overflows Past 2.1 Billion Rows" section, with a workaround
  pointing at `LongCountAsync()` / `LongCount()` for big tables and `.Any()`
  for emptiness checks. No behavioural change.

### Changed (docs and tests only)

- **Down-migration docs clarified.** `docs/limitations.md` previously listed
  "Down-migrations / rollbacks" under *ALTER TABLE limits*, which conflated two
  separate things. Moved it into its own "Down-Migrations / Rollbacks: Unsafe
  by Default" section that's honest about the SQL-generator-vs-policy split:
  ClickHouse's lack of multi-statement transactions is what makes rollback
  unsafe; the scaffolder's `ClickHouseDownMigrationNotSupportedException`
  injection is a policy choice on top of that, not a SQL-generator
  capability gap. Hand-written `Down()` bodies *can* emit valid reverse DDL
  (`DROP TABLE`, `ALTER TABLE DROP COLUMN`, `RENAME TABLE`, etc.) and the
  migrator will execute them — users who choose to hand-write Downs accept
  the partial-failure risk knowingly. `docs/migrations/overview.md` updated
  to point at the new framing.
- **`MigrationRollbackHardeningTests` renamed to
  `HandWrittenDownMigrationsExecuteCorrectlyTests`.** The original name
  suggested rollback was a first-class supported feature; the new name
  describes what the test actually pins — that *if* a user chooses to
  hand-write a `Down()`, the SQL generator's reverse-DDL coverage and the
  migrator's execution path both work end-to-end. The test's migration IDs
  were also given proper 14-digit `yyyyMMddHHmmss` timestamp prefixes so EF
  Core's `MigrationsAssembly.FindMigrationId` resolves them.

- **`ExceptionPiiHardeningTests.RawSqlAdversarialFailure_…`** renamed to
  `RawSqlAdversarialQuery_BindsValueNotConcatenated_NoPiiInLogs` and reworked.
  The original test asserted an exception was thrown when `FromSqlRaw` ran
  against a parameterised query — pinning the *pre-placeholder-rewriter*
  broken state. With the rewriter the query now succeeds; the test was
  failing because no exception is thrown. The new assertion pins the
  security contract under the post-rewrite contract: the query succeeds,
  the canary value is bound through the wire protocol (no string
  concatenation, no injection vector), no rows match, and no PII appears
  in exceptions because there are no exceptions.

- **Column-argument `Math.*` translator coverage.** `MathFunctionCoverageTests`
  exercises every registered method but every trig / log test uses a *constant*
  argument (`Math.Sin(0)`, `Math.Log(Math.E)`), which C# / EF Core constant-fold
  client-side before the translator runs. The translator was therefore unverified
  end-to-end for column-arg calls — exactly the `Math.Min`/`Math.Max` silent-
  client-eval pattern this release also fixes. Added
  `MathFunctionColumnArgHardeningTests` (10 tests) that pin server-side
  translation for `Math.Sin/Cos/Tan/Asin/Sinh/Log/Log10/Log2/Exp/Cbrt`
  applied to a column.

- **`DateTime?` subtraction.** `ClickHouseSqlTranslatingExpressionVisitor.VisitBinary`'s
  guard `Left.Type == typeof(DateTime) && Right.Type == typeof(DateTime)` doesn't
  match `Nullable<DateTime>` operands. The fallback (base translation) is now
  pinned by `NullableDateTimeArithmeticHardeningTests` to lock that the SQL stays
  server-side, with a stronger assertion that rejects client-side fallback shapes.

### Potentially breaking (justified in a patch — previous behaviours were bugs)

- JSON keys stored by `HasTypedJson<T>()` now use the C# property name
  (e.g. `"CustomerName"`) instead of the snake_case variant (`"customer_name"`).
  Any rows previously inserted via this converter will deserialise with empty
  fields after the upgrade (the deserialiser no longer maps `customer_name` →
  `CustomerName`). If you have such data, decorate the POCO properties with
  `[JsonPropertyName("customer_name")]` to keep reading the old shape, or
  rewrite the affected columns. Subcolumn paths (`Metadata.CustomerName`) and
  `WHERE` filters over JSON subfields begin working from this release.
- Any code that called `HasDefaultExpression(...)` while *intentionally*
  relying on the CLR default to overwrite the server's DEFAULT now has its
  behaviour flipped: the server expression wins on CLR-default values. If
  you actually wanted the CLR-default-overwrite semantics, drop the
  `HasDefaultExpression` call (it wasn't doing anything useful for that
  case anyway — the server expression was being suppressed by the INSERT).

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
