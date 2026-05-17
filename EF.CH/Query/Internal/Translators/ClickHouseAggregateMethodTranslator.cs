using System.Reflection;
using EF.CH.Metadata;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace EF.CH.Query.Internal.Translators;

/// <summary>
/// Translates LINQ aggregate methods to ClickHouse SQL aggregate functions.
/// Uses *OrNull variants per design decision for null-safe behavior.
/// </summary>
public class ClickHouseAggregateMethodCallTranslator
{
    private readonly ClickHouseSqlExpressionFactory _sqlExpressionFactory;
    private readonly IRelationalTypeMappingSource _typeMappingSource;

    // Model reference for defaultForNull lookups during translation
    private IModel? _currentModel;

    public ClickHouseAggregateMethodCallTranslator(
        ClickHouseSqlExpressionFactory sqlExpressionFactory,
        IRelationalTypeMappingSource typeMappingSource)
    {
        _sqlExpressionFactory = sqlExpressionFactory;
        _typeMappingSource = typeMappingSource;
    }

    public SqlExpression? Translate(
        IModel model,
        MethodInfo method,
        EnumerableExpression source,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        // Store model for defaultForNull lookups
        _currentModel = model;

        // Merge-sentinel: the preprocessor rewrote `g.XxxMerge(sel)` into a surrogate
        // Enumerable.Sum/Count/… with the selector wrapped in ClickHouseFunctions.MergeSentinel.
        // The selector was translated to a ClickHouseMergeSentinelExpression; unwrap it here
        // and emit the real xxxMerge(state) function, bypassing the outer surrogate aggregate.
        if (source.Selector is Expressions.ClickHouseMergeSentinelExpression sentinel)
        {
            // Use the sentinel's own (real) return type — that's what the user declared —
            // and ignore the outer surrogate method's return type.
            return TranslateMergeSentinel(sentinel, sentinel.Type);
        }

        // Handle ClickHouseAggregates extension methods (primarily from MV contexts where
        // the preprocessor rewrite does not run — those are static-form calls, not IGrouping-form).
        if (method.DeclaringType?.FullName == "EF.CH.Extensions.ClickHouseAggregates")
        {
            return TranslateClickHouseAggregate(method, source, arguments);
        }

        // Only handle Queryable and Enumerable extension methods
        if (method.DeclaringType != typeof(Queryable) &&
            method.DeclaringType != typeof(Enumerable))
        {
            return null;
        }

        var methodName = method.Name;

        // Get the selector expression if present - for scalar aggregates,
        // the selector is passed in arguments[0]
        var selector = arguments.Count > 0 ? arguments[0] : null;

        return methodName switch
        {
            nameof(Queryable.Average) => TranslateAverage(source, selector, method.ReturnType),
            nameof(Queryable.Sum) => TranslateSum(source, selector, method.ReturnType),
            nameof(Queryable.Min) => TranslateMin(source, selector, method.ReturnType),
            nameof(Queryable.Max) => TranslateMax(source, selector, method.ReturnType),
            nameof(Queryable.Count) => TranslateCount(source, selector),
            nameof(Queryable.LongCount) => TranslateLongCount(source, selector),
            _ => null
        };
    }

    /// <summary>
    /// Translates Average to avgOrNull for null-safe behavior.
    /// For defaultForNull columns, uses avgOrNullIf to exclude defaultForNull values.
    /// </summary>
    private SqlExpression? TranslateAverage(
        EnumerableExpression source,
        SqlExpression? selector,
        Type returnType)
    {
        var argument = GetAggregateArgument(source, selector);
        if (argument is null)
        {
            return null;
        }

        // No CLR-side type coercion before the aggregate: ClickHouse's avgOrNull(numeric)
        // returns Nullable(Float64) regardless of the input numeric type, so an "integer
        // division" cast is unnecessary — and *actively harmful* on nullable integer columns
        // because EF Core's ColumnExpression reports the underlying CLR type
        // (e.g. typeof(int)) with nullability tracked on IsNullable, so naive
        // `argument.Type == typeof(int)` checks match nullable columns and emit
        // `CAST(col, 'Float64')` which ClickHouse 25.6 rejects with code 349 on NULL rows.

        // Check if this column has a defaultForNull default
        var defaultForNullCondition = TryCreateSentinelExclusionCondition(argument);
        var avgCall = defaultForNullCondition != null
            ? _sqlExpressionFactory.Function(
                "avgOrNullIf",
                [argument, defaultForNullCondition],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType)
            : _sqlExpressionFactory.Function(
                "avgOrNull",
                [argument],
                nullable: true,
                argumentsPropagateNullability: [false],
                returnType);

        // ClickHouse's avgOrNull always returns Nullable(Float64) — even for Decimal inputs.
        // EF Core's typed Average overloads expect the .NET return type to match
        // (decimal?, float?, etc.), so a wire-level Float64 → decimal/Single cast fails
        // during materialisation with InvalidCastException. Wrap the call in a SQL-side
        // CAST back to the requested type so the driver hands EF the matching CLR type.
        var underlyingReturnType = Nullable.GetUnderlyingType(returnType) ?? returnType;
        if (underlyingReturnType == typeof(decimal) || underlyingReturnType == typeof(float))
        {
            var resultMapping = ResolveAverageResultMapping(argument, underlyingReturnType);
            if (resultMapping is not null)
            {
                return _sqlExpressionFactory.Convert(avgCall, returnType, resultMapping);
            }
        }

        return avgCall;
    }

    /// <summary>
    /// Picks the type mapping the average's <c>CAST(avgOrNull(…), …)</c> coercion should
    /// target. For decimal inputs we preserve the source column's precision/scale; for
    /// float we just use <c>Nullable(Float32)</c>.
    /// </summary>
    private RelationalTypeMapping? ResolveAverageResultMapping(SqlExpression argument, Type underlyingReturnType)
    {
        if (underlyingReturnType == typeof(decimal))
        {
            // Prefer the source column's Decimal store type so the result precision matches
            // the user's column declaration. Fall through to the type mapping source's
            // default Decimal mapping if the source isn't a Decimal (rare — Average over a
            // non-decimal selector projected back to decimal).
            if (argument.TypeMapping is { StoreType: string sourceStoreType }
                && sourceStoreType.Contains("Decimal", StringComparison.OrdinalIgnoreCase))
            {
                var inner = sourceStoreType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase)
                    ? sourceStoreType.Substring("Nullable(".Length, sourceStoreType.Length - "Nullable(".Length - 1)
                    : sourceStoreType;
                var nullableStore = $"Nullable({inner})";
                return argument.TypeMapping.WithStoreTypeAndSize(nullableStore, argument.TypeMapping.Size);
            }
            var decimalMapping = _typeMappingSource.FindMapping(typeof(decimal?));
            return decimalMapping?.StoreType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase) == true
                ? decimalMapping
                : decimalMapping?.WithStoreTypeAndSize($"Nullable({decimalMapping.StoreType})", decimalMapping.Size);
        }

        if (underlyingReturnType == typeof(float))
        {
            var floatMapping = _typeMappingSource.FindMapping(typeof(float?))
                                ?? _typeMappingSource.FindMapping(typeof(float));
            if (floatMapping is null)
            {
                return null;
            }
            return floatMapping.StoreType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase)
                ? floatMapping
                : floatMapping.WithStoreTypeAndSize($"Nullable({floatMapping.StoreType})", floatMapping.Size);
        }

        return null;
    }

    /// <summary>
    /// Translates Sum to sumOrNull for null-safe behavior.
    /// For defaultForNull columns, uses sumOrNullIf to exclude defaultForNull values.
    /// ClickHouse sumOrNull returns Nullable(Int64); we adapt to the requested .NET return type
    /// without ever wrapping the raw NULL in a non-nullable CAST (which CH 25.6 rejects with code 349).
    /// </summary>
    private SqlExpression? TranslateSum(
        EnumerableExpression source,
        SqlExpression? selector,
        Type returnType)
    {
        var argument = GetAggregateArgument(source, selector);
        if (argument is null)
        {
            return null;
        }

        // ClickHouse sumOrNull returns Nullable(Int64) at the server level.
        var clickHouseReturnType = typeof(long?);

        SqlExpression sumExpr;

        var defaultForNullCondition = TryCreateSentinelExclusionCondition(argument);
        if (defaultForNullCondition != null)
        {
            sumExpr = _sqlExpressionFactory.Function(
                "sumOrNullIf",
                [argument, defaultForNullCondition],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                clickHouseReturnType);
        }
        else
        {
            sumExpr = _sqlExpressionFactory.Function(
                "sumOrNull",
                [argument],
                nullable: true,
                argumentsPropagateNullability: [false],
                clickHouseReturnType);
        }

        return AdaptSumOrNullToReturnType(sumExpr, returnType, source, argument);
    }

    /// <summary>
    /// Translates Min to minOrNull for null-safe behavior.
    /// For defaultForNull columns, uses minOrNullIf to exclude defaultForNull values.
    /// </summary>
    private SqlExpression? TranslateMin(
        EnumerableExpression source,
        SqlExpression? selector,
        Type returnType)
    {
        var argument = GetAggregateArgument(source, selector);
        if (argument is null)
        {
            return null;
        }

        // Check if this column has a defaultForNull default
        var defaultForNullCondition = TryCreateSentinelExclusionCondition(argument);
        if (defaultForNullCondition != null)
        {
            // Use minOrNullIf(value, condition) to exclude defaultForNull values
            return _sqlExpressionFactory.Function(
                "minOrNullIf",
                [argument, defaultForNullCondition],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType);
        }

        return _sqlExpressionFactory.Function(
            "minOrNull",
            [argument],
            nullable: true,
            argumentsPropagateNullability: [false],
            returnType);
    }

    /// <summary>
    /// Translates Max to maxOrNull for null-safe behavior.
    /// For defaultForNull columns, uses maxOrNullIf to exclude defaultForNull values.
    /// </summary>
    private SqlExpression? TranslateMax(
        EnumerableExpression source,
        SqlExpression? selector,
        Type returnType)
    {
        var argument = GetAggregateArgument(source, selector);
        if (argument is null)
        {
            return null;
        }

        // Check if this column has a defaultForNull default
        var defaultForNullCondition = TryCreateSentinelExclusionCondition(argument);
        if (defaultForNullCondition != null)
        {
            // Use maxOrNullIf(value, condition) to exclude defaultForNull values
            return _sqlExpressionFactory.Function(
                "maxOrNullIf",
                [argument, defaultForNullCondition],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType);
        }

        return _sqlExpressionFactory.Function(
            "maxOrNull",
            [argument],
            nullable: true,
            argumentsPropagateNullability: [false],
            returnType);
    }

    /// <summary>
    /// Translates Count. Count always returns 0 for empty sets, not NULL.
    /// ClickHouse returns UInt64, we wrap in toInt32() for .NET compatibility.
    /// </summary>
    private SqlExpression? TranslateCount(
        EnumerableExpression source,
        SqlExpression? predicate)
    {
        SqlExpression countExpr;

        // Simple count without predicate: count()
        if (predicate is null)
        {
            countExpr = _sqlExpressionFactory.Function(
                "count",
                Array.Empty<SqlExpression>(),
                nullable: false,
                argumentsPropagateNullability: Array.Empty<bool>(),
                typeof(ulong));
        }
        else
        {
            // Count with predicate: countIf(predicate)
            countExpr = _sqlExpressionFactory.Function(
                "countIf",
                [predicate],
                nullable: false,
                argumentsPropagateNullability: [false],
                typeof(ulong));
        }

        // Wrap in toInt32() for .NET Int32 compatibility
        return _sqlExpressionFactory.Function(
            "toInt32",
            [countExpr],
            nullable: false,
            argumentsPropagateNullability: [false],
            typeof(int));
    }

    /// <summary>
    /// Translates LongCount. Always returns 0 for empty sets.
    /// ClickHouse returns UInt64, we wrap in toInt64() for .NET compatibility.
    /// </summary>
    private SqlExpression? TranslateLongCount(
        EnumerableExpression source,
        SqlExpression? predicate)
    {
        SqlExpression countExpr;

        // Simple count without predicate
        if (predicate is null)
        {
            countExpr = _sqlExpressionFactory.Function(
                "count",
                Array.Empty<SqlExpression>(),
                nullable: false,
                argumentsPropagateNullability: Array.Empty<bool>(),
                typeof(ulong));
        }
        else
        {
            // Count with predicate
            countExpr = _sqlExpressionFactory.Function(
                "countIf",
                [predicate],
                nullable: false,
                argumentsPropagateNullability: [false],
                typeof(ulong));
        }

        // Wrap in toInt64() for .NET Int64 compatibility
        return _sqlExpressionFactory.Function(
            "toInt64",
            [countExpr],
            nullable: false,
            argumentsPropagateNullability: [false],
            typeof(long));
    }

    /// <summary>
    /// Gets the argument expression for an aggregate function.
    /// In EF Core 10+, the translated selector is in EnumerableExpression.Selector,
    /// not in the arguments list.
    /// </summary>
    private SqlExpression? GetAggregateArgument(EnumerableExpression source, SqlExpression? selector)
    {
        // First check if selector was passed directly (some code paths)
        if (selector is SqlExpression sqlSelector)
        {
            return sqlSelector;
        }

        // In EF Core 10+, the selector is stored in EnumerableExpression.Selector
        // after being translated
        if (source.Selector is SqlExpression sourceSelector)
        {
            return sourceSelector;
        }

        // For simple aggregates like Count(), we might not have a selector
        return null;
    }

    /// <summary>
    /// Creates a condition to exclude defaultForNull values from aggregation.
    /// Returns column != defaultForNull for columns with defaultForNull defaults.
    /// </summary>
    /// <remarks>
    /// Looks up defaultForNull annotations directly from the model to automatically exclude
    /// defaultForNull values (which represent NULL in .NET) from aggregate calculations.
    /// </remarks>
    private SqlExpression? TryCreateSentinelExclusionCondition(SqlExpression argument)
    {
        // Only handle column expressions
        if (argument is not ColumnExpression column || _currentModel == null)
        {
            return null;
        }

        // Look up the defaultForNull value for this column from the model
        var defaultForNull = FindDefaultForNullValue(column);
        if (defaultForNull == null)
        {
            return null;
        }

        // Create: column != defaultForNull
        var typeMapping = _typeMappingSource.FindMapping(defaultForNull.GetType());
        var defaultForNullConstant = _sqlExpressionFactory.Constant(defaultForNull, typeMapping);
        return _sqlExpressionFactory.NotEqual(column, defaultForNullConstant);
    }

    /// <summary>
    /// Finds the defaultForNull value for a column by looking up the property in the model.
    /// </summary>
    private object? FindDefaultForNullValue(ColumnExpression column)
    {
        if (_currentModel == null)
        {
            return null;
        }

        // Search all entity types for a property matching this column
        foreach (var entityType in _currentModel.GetEntityTypes())
        {
            var tableName = entityType.GetTableName();
            if (tableName == null)
            {
                continue;
            }

            // Check if this column belongs to this table
            // ColumnExpression.TableAlias might differ, so we match by column name
            foreach (var property in entityType.GetProperties())
            {
                var columnName = property.GetColumnName() ?? property.Name;
                if (string.Equals(columnName, column.Name, StringComparison.OrdinalIgnoreCase))
                {
                    // Found matching property, check for defaultForNull annotation
                    var annotation = property.FindAnnotation(ClickHouseAnnotationNames.DefaultForNull);
                    if (annotation?.Value != null)
                    {
                        return annotation.Value;
                    }
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Translates ClickHouseAggregates extension methods to ClickHouse SQL aggregate functions.
    /// </summary>
    private SqlExpression? TranslateClickHouseAggregate(
        MethodInfo method,
        EnumerableExpression source,
        IReadOnlyList<SqlExpression> arguments)
    {
        var methodName = method.Name;
        var returnType = method.ReturnType;

        // Get the aggregate argument (the selector expression result)
        var argument = GetAggregateArgument(source, arguments.Count > 0 ? arguments[0] : null);

        return methodName switch
        {
            // Phase 1 - Simple single-selector aggregates
            "Uniq" => TranslateSimpleAggregate("uniq", argument, typeof(ulong)),
            "UniqExact" => TranslateSimpleAggregate("uniqExact", argument, typeof(ulong)),
            "AnyValue" => TranslateSimpleAggregate("any", argument, returnType),
            "AnyLastValue" => TranslateSimpleAggregate("anyLast", argument, returnType),

            // Phase 1 - Two-selector aggregates
            "ArgMax" => TranslateTwoArgAggregate("argMax", arguments, returnType),
            "ArgMin" => TranslateTwoArgAggregate("argMin", arguments, returnType),

            // Phase 2 - Statistical aggregates
            "Median" => TranslateSimpleAggregate("median", argument, typeof(double)),
            "StddevPop" => TranslateSimpleAggregate("stddevPop", argument, typeof(double)),
            "StddevSamp" => TranslateSimpleAggregate("stddevSamp", argument, typeof(double)),
            "VarPop" => TranslateSimpleAggregate("varPop", argument, typeof(double)),
            "VarSamp" => TranslateSimpleAggregate("varSamp", argument, typeof(double)),

            // Phase 2 - Parameterized aggregates
            "Quantile" => TranslateQuantile(arguments),

            // Approximate count distinct
            "UniqCombined" => TranslateSimpleAggregate("uniqCombined", argument, typeof(ulong)),
            "UniqCombined64" => TranslateSimpleAggregate("uniqCombined64", argument, typeof(ulong)),
            "UniqHLL12" => TranslateSimpleAggregate("uniqHLL12", argument, typeof(ulong)),
            "UniqTheta" => TranslateSimpleAggregate("uniqTheta", argument, typeof(ulong)),

            // Quantile variants
            "QuantileTDigest" => TranslateParametricQuantile("quantileTDigest", arguments),
            "QuantileDD" => TranslateQuantileDD(arguments),
            "QuantileExact" => TranslateParametricQuantile("quantileExact", arguments),
            "QuantileTiming" => TranslateParametricQuantile("quantileTiming", arguments),

            // Multi-quantile
            "Quantiles" => TranslateMultiQuantile("quantiles", arguments),
            "QuantilesTDigest" => TranslateMultiQuantile("quantilesTDigest", arguments),

            // Phase 3 - Array aggregates
            "GroupArray" => TranslateGroupArray(arguments, returnType),
            "GroupUniqArray" => TranslateSimpleAggregate("groupUniqArray", argument, returnType),
            "TopK" => TranslateTopK(arguments, returnType),
            "TopKWeighted" => TranslateTopKWeighted(arguments, returnType),

            // State combinators - return byte[] for AggregatingMergeTree storage
            "CountState" => TranslateNoArgAggregate("countState", typeof(byte[])),
            "SumState" => TranslateSimpleAggregate("sumState", argument, typeof(byte[])),
            "AvgState" => TranslateSimpleAggregate("avgState", argument, typeof(byte[])),
            "MinState" => TranslateSimpleAggregate("minState", argument, typeof(byte[])),
            "MaxState" => TranslateSimpleAggregate("maxState", argument, typeof(byte[])),
            "UniqState" => TranslateSimpleAggregate("uniqState", argument, typeof(byte[])),
            "UniqExactState" => TranslateSimpleAggregate("uniqExactState", argument, typeof(byte[])),
            "QuantileState" => TranslateQuantileState(arguments),
            "AnyState" => TranslateSimpleAggregate("anyState", argument, typeof(byte[])),
            "AnyLastState" => TranslateSimpleAggregate("anyLastState", argument, typeof(byte[])),

            // Merge combinators - read from AggregatingMergeTree state columns
            "CountMerge" => TranslateSimpleAggregate("countMerge", argument, typeof(long)),
            "SumMerge" => TranslateSimpleAggregate("sumMerge", argument, returnType),
            "AvgMerge" => TranslateSimpleAggregate("avgMerge", argument, typeof(double)),
            "MinMerge" => TranslateSimpleAggregate("minMerge", argument, returnType),
            "MaxMerge" => TranslateSimpleAggregate("maxMerge", argument, returnType),
            "UniqMerge" => TranslateSimpleAggregate("uniqMerge", argument, typeof(ulong)),
            "UniqExactMerge" => TranslateSimpleAggregate("uniqExactMerge", argument, typeof(ulong)),
            "QuantileMerge" => TranslateQuantileMerge(arguments),
            "AnyMerge" => TranslateSimpleAggregate("anyMerge", argument, returnType),
            "AnyLastMerge" => TranslateSimpleAggregate("anyLastMerge", argument, returnType),

            // If combinators - conditional aggregation
            "CountIf" => TranslateCountIfCombinator(argument),
            "SumIf" => TranslateSumIfCombinator(arguments, returnType),
            "AvgIf" => TranslateIfCombinator("avgIf", arguments, typeof(double)),
            "MinIf" => TranslateIfCombinator("minIf", arguments, returnType),
            "MaxIf" => TranslateIfCombinator("maxIf", arguments, returnType),
            "UniqIf" => TranslateIfCombinator("uniqIf", arguments, typeof(ulong)),
            "UniqExactIf" => TranslateIfCombinator("uniqExactIf", arguments, typeof(ulong)),
            "AnyIf" => TranslateIfCombinator("anyIf", arguments, returnType),
            "AnyLastIf" => TranslateIfCombinator("anyLastIf", arguments, returnType),
            "QuantileIf" => TranslateQuantileIf(arguments),
            "ArgMaxIf" => TranslateTwoArgIfCombinator("argMaxIf", arguments, returnType),
            "ArgMinIf" => TranslateTwoArgIfCombinator("argMinIf", arguments, returnType),
            "TopKIf" => TranslateTopKIf(arguments, returnType),
            "TopKWeightedIf" => TranslateTopKWeightedIf(arguments, returnType),
            "GroupArrayIf" => TranslateGroupArrayIf(arguments, returnType),
            "GroupUniqArrayIf" => TranslateGroupUniqArrayIf(arguments, returnType),
            "MedianIf" => TranslateIfCombinator("medianIf", arguments, typeof(double)),
            "StddevPopIf" => TranslateIfCombinator("stddevPopIf", arguments, typeof(double)),
            "StddevSampIf" => TranslateIfCombinator("stddevSampIf", arguments, typeof(double)),
            "VarPopIf" => TranslateIfCombinator("varPopIf", arguments, typeof(double)),
            "VarSampIf" => TranslateIfCombinator("varSampIf", arguments, typeof(double)),
            "UniqCombinedIf" => TranslateIfCombinator("uniqCombinedIf", arguments, typeof(ulong)),
            "UniqCombined64If" => TranslateIfCombinator("uniqCombined64If", arguments, typeof(ulong)),
            "UniqHLL12If" => TranslateIfCombinator("uniqHLL12If", arguments, typeof(ulong)),
            "UniqThetaIf" => TranslateIfCombinator("uniqThetaIf", arguments, typeof(ulong)),
            "QuantileTDigestIf" => TranslateParametricIfCombinator("quantileTDigestIf", arguments),
            "QuantileExactIf" => TranslateParametricIfCombinator("quantileExactIf", arguments),
            "QuantileTimingIf" => TranslateParametricIfCombinator("quantileTimingIf", arguments),
            "QuantileDDIf" => TranslateQuantileDDIf(arguments),
            "QuantilesIf" => TranslateMultiQuantileIf("quantilesIf", arguments),
            "QuantilesTDigestIf" => TranslateMultiQuantileIf("quantilesTDigestIf", arguments),

            // Typed-return aggregates — surface the native ClickHouse return type.
            // count() / sum() in ClickHouse already return UInt64 / Int64; this
            // path lets users skip the (ulong) cast in their projections.
            "CountUInt64" => TranslateNoArgAggregate("count", typeof(ulong)),
            "SumUInt64" => TranslateSimpleAggregate("sum", argument, typeof(ulong)),

            _ => null
        };
    }

    private SqlExpression? TranslateSimpleAggregate(string functionName, SqlExpression? argument, Type returnType)
    {
        if (argument == null)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            functionName,
            [argument],
            nullable: true,
            argumentsPropagateNullability: [false],
            returnType);
    }

    private SqlExpression? TranslateTwoArgAggregate(string functionName, IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        if (arguments.Count < 2)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            functionName,
            [arguments[0], arguments[1]],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            returnType);
    }

    private SqlExpression? TranslateQuantile(IReadOnlyList<SqlExpression> arguments)
    {
        // Quantile(source, level, selector) - level is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];

        // Extract the level constant
        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        // Create quantile(level)(column) as a nested function call
        // ClickHouse parametric aggregate: quantile(0.95)(column)
        var innerFunction = _sqlExpressionFactory.Function(
            $"quantile({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(double));

        return innerFunction;
    }

    private SqlExpression? TranslateGroupArray(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        if (arguments.Count == 1)
        {
            // Simple groupArray(column)
            return _sqlExpressionFactory.Function(
                "groupArray",
                [arguments[0]],
                nullable: true,
                argumentsPropagateNullability: [false],
                returnType);
        }
        else if (arguments.Count >= 2)
        {
            // groupArray(maxSize)(column) - maxSize is arguments[0], selector is arguments[1]
            var maxSizeArg = arguments[0];
            var selectorArg = arguments[1];

            if (maxSizeArg is SqlConstantExpression maxSizeConstant && maxSizeConstant.Value is int maxSize)
            {
                return _sqlExpressionFactory.Function(
                    $"groupArray({maxSize})",
                    [selectorArg],
                    nullable: true,
                    argumentsPropagateNullability: [false],
                    returnType);
            }
        }

        return null;
    }

    private SqlExpression? TranslateTopK(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        // TopK(source, k, selector) - k is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var kArg = arguments[0];
        var selectorArg = arguments[1];

        if (kArg is SqlConstantExpression kConstant && kConstant.Value is int k)
        {
            return _sqlExpressionFactory.Function(
                $"topK({k})",
                [selectorArg],
                nullable: true,
                argumentsPropagateNullability: [false],
                returnType);
        }

        return null;
    }

    /// <summary>
    /// Translates no-argument aggregate functions like countState().
    /// </summary>
    private SqlExpression? TranslateNoArgAggregate(string functionName, Type returnType)
    {
        return _sqlExpressionFactory.Function(
            functionName,
            Array.Empty<SqlExpression>(),
            nullable: true,
            argumentsPropagateNullability: Array.Empty<bool>(),
            returnType);
    }

    /// <summary>
    /// Translates quantileState(level)(column) - parametric aggregate state function.
    /// </summary>
    private SqlExpression? TranslateQuantileState(IReadOnlyList<SqlExpression> arguments)
    {
        // QuantileState(source, level, selector) - level is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];

        // Extract the level constant
        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        // Create quantileState(level)(column) as a nested function call
        return _sqlExpressionFactory.Function(
            $"quantileState({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(byte[]));
    }

    /// <summary>
    /// Translates quantileMerge(level)(stateColumn) - merges quantile states.
    /// </summary>
    private SqlExpression? TranslateQuantileMerge(IReadOnlyList<SqlExpression> arguments)
    {
        // QuantileMerge(source, level, stateSelector) - level is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];

        // Extract the level constant
        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        // Create quantileMerge(level)(column) as a nested function call
        return _sqlExpressionFactory.Function(
            $"quantileMerge({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(double));
    }

    /// <summary>
    /// Translates countIf(condition) - the CountIf combinator with just a predicate.
    /// </summary>
    private SqlExpression? TranslateCountIfCombinator(SqlExpression? predicate)
    {
        if (predicate == null)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            "countIf",
            [predicate],
            nullable: false,
            argumentsPropagateNullability: [false],
            typeof(long));
    }

    /// <summary>
    /// Translates If combinators like sumIf(column, condition), avgIf(column, condition), etc.
    /// When the selector is a defaultForNull column, the sentinel-exclusion is ANDed into the
    /// predicate; for sum/avg/min/max the function is also upgraded to its *OrNullIf variant so
    /// all-sentinel slices return NULL instead of 0 (matching the defaultForNull contract).
    /// </summary>
    private SqlExpression? TranslateIfCombinator(
        string functionName,
        IReadOnlyList<SqlExpression> arguments,
        Type returnType)
    {
        // Pattern: SumIf(source, selector, predicate) - selector is arguments[0], predicate is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var selectorArg = arguments[0];
        var predicateArg = arguments[1];

        var sentinelCondition = TryCreateSentinelExclusionCondition(selectorArg);
        if (sentinelCondition != null)
        {
            predicateArg = _sqlExpressionFactory.AndAlso(predicateArg, sentinelCondition);
            functionName = UpgradeToOrNullIf(functionName);
        }

        return _sqlExpressionFactory.Function(
            functionName,
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            returnType);
    }

    /// <summary>
    /// Translates SumIf with defaultForNull sentinel composition and Int64 return-type coercion.
    /// Mirrors the Int64-wrap-in-Convert pattern from TranslateSum so SumIf&lt;T, decimal&gt;
    /// yields the user's declared return type rather than the raw ClickHouse Int64.
    /// </summary>
    private SqlExpression? TranslateSumIfCombinator(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        if (arguments.Count < 2)
        {
            return null;
        }

        var selectorArg = arguments[0];
        var predicateArg = arguments[1];

        var functionName = "sumIf";
        var sentinelCondition = TryCreateSentinelExclusionCondition(selectorArg);
        if (sentinelCondition != null)
        {
            predicateArg = _sqlExpressionFactory.AndAlso(predicateArg, sentinelCondition);
            functionName = "sumOrNullIf";
        }

        // ClickHouse sumIf / sumOrNullIf returns Nullable(Int64); reshape to the .NET return type
        // without falling into the CAST(NULL, 'Int64') trap on empty groups. Pass selectorArg
        // so AdaptSumOrNullToReturnType can read the source column's Decimal(P, S) when
        // narrowing to decimal? — without it, SumIf<…, decimal> would silently fall back to
        // the default decimal mapping and lose the column's actual scale.
        var clickHouseReturnType = typeof(long?);
        var sumExpr = _sqlExpressionFactory.Function(
            functionName,
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            clickHouseReturnType);

        return AdaptSumOrNullToReturnType(sumExpr, returnType, argument: selectorArg);
    }

    /// <summary>
    /// Adapts a <c>sumOrNull(...)</c> / <c>sumOrNullIf(...)</c> result (typed as <c>Nullable(Int64)</c>)
    /// to the user's declared .NET return type:
    /// <list type="bullet">
    /// <item>Nullable target, same width (<c>long?</c>): return as-is — the inner function already
    /// produces the right shape.</item>
    /// <item>Nullable target, different width (<c>int?</c>, <c>short?</c>, …): emit
    /// <c>CAST(sumOrNull(...), 'Nullable(Int32)')</c> so an empty group's NULL passes through.</item>
    /// <item>Non-nullable target (<c>long</c>, <c>int</c>, …): coalesce the NULL to 0 first, then cast
    /// if the width differs. This preserves <see cref="System.Linq.Enumerable.Sum(IEnumerable{long})"/>'s "0 for empty"
    /// contract without ever asking ClickHouse to <c>CAST(NULL, 'Int64')</c>.</item>
    /// </list>
    /// </summary>
    private SqlExpression AdaptSumOrNullToReturnType(SqlExpression sumExpr, Type returnType, EnumerableExpression? source = null, SqlExpression? argument = null)
    {
        var underlying = Nullable.GetUnderlyingType(returnType) ?? returnType;

        // Same width as ClickHouse's natural sumOrNull return (Int64): no cast needed. EF's
        // aggregate shaper already wraps the projection in a Nullable<T>, so a NULL from an
        // empty group flows through to .NET as null on a Sum<long?> projection, while a
        // populated group reads as long via the outer (long? → long) shaper convert.
        if (underlying == typeof(long))
        {
            return sumExpr;
        }

        if (returnType != underlying)
        {
            // Narrower nullable target (e.g. int?, short?, decimal?). Cast to Nullable(<width>)
            // so an empty group's NULL is preserved through the cast.
            //
            // For decimal we MUST preserve the source column's P/S: a hardcoded
            // Nullable(Decimal128(9)) cast would lose precision when the source scale > 9,
            // and the function-call form `Function("CAST", …, 'Nullable(Decimal128(9))')`
            // doesn't attach the cast target's TypeMapping to the result — so EF Core's
            // shaper falls back to the default decimal mapping (Decimal(18, 4)) and
            // materialises with only 4 fractional digits regardless of the SQL CAST.
            // Use Convert(…) with an explicit mapping so the StoreType (and scale) flows
            // downstream to the shaper.
            var castMapping = ResolveSumCastMapping(argument, underlying, nullableTarget: true);
            if (castMapping is not null)
            {
                return _sqlExpressionFactory.Convert(sumExpr, returnType, castMapping);
            }

            var chType = ClickHouseCastTypeNameFor(underlying) ?? "Int64";
            return _sqlExpressionFactory.Function(
                "CAST",
                [sumExpr, _sqlExpressionFactory.Constant($"Nullable({chType})")],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType);
        }

        // Narrower non-nullable target (e.g. int, short, decimal). Coalesce NULL → 0 first,
        // then narrow. This preserves Enumerable.Sum's "0 for empty" contract without ever
        // asking ClickHouse to CAST(NULL, '<non-nullable>') — which CH 25.6 rejects with
        // code 349. EF Core 10's Sum translator normalises the nullable-selector overload
        // (`Sum(IQueryable<decimal?>)`) to the non-nullable result type, so this branch is
        // hit for `decimal?` selectors too — apply the same source-scale preservation here.
        var zero = _sqlExpressionFactory.Constant(0L, _typeMappingSource.FindMapping(typeof(long)));
        var coalesced = _sqlExpressionFactory.Function(
            "ifNull",
            [sumExpr, zero],
            nullable: false,
            argumentsPropagateNullability: [false, false],
            typeof(long));
        var nonNullableCastMapping = ResolveSumCastMapping(argument, underlying, nullableTarget: false);
        return nonNullableCastMapping is not null
            ? _sqlExpressionFactory.Convert(coalesced, returnType, nonNullableCastMapping)
            : _sqlExpressionFactory.Convert(coalesced, returnType);
    }

    private static string? ClickHouseCastTypeNameFor(Type clrType) => clrType.Name switch
    {
        "Int64" => "Int64",
        "Int32" => "Int32",
        "Int16" => "Int16",
        "SByte" => "Int8",
        "UInt64" => "UInt64",
        "UInt32" => "UInt32",
        "UInt16" => "UInt16",
        "Byte" => "UInt8",
        "Single" => "Float32",
        "Double" => "Float64",
        // Decimal intentionally omitted — handled in ResolveSumCastMapping so the
        // source column's scale flows through. The legacy fallback below uses
        // Decimal128(9) which truncates anything past 9 fractional digits.
        "Decimal" => "Decimal128(9)",
        _ => null,
    };

    /// <summary>
    /// For sum result narrowing/widening casts, returns the TypeMapping the
    /// <c>Convert(sumOrNull(...), ...)</c> should target. The mapping flows downstream
    /// so EF Core's shaper materialises with the correct scale.
    /// </summary>
    /// <remarks>
    /// Returns non-null only for <see cref="decimal"/> at the moment — that's the case
    /// where source-column precision/scale must be preserved instead of using a default.
    /// Other numeric targets keep using the existing function-call CAST shape (their
    /// store-type strings have no scale to misrepresent).
    /// </remarks>
    private RelationalTypeMapping? ResolveSumCastMapping(SqlExpression? argument, Type underlyingReturnType, bool nullableTarget)
    {
        if (underlyingReturnType != typeof(decimal))
        {
            return null;
        }

        // Resolve the inner Decimal store type — prefer the source column's exact P/S so
        // the round-trip doesn't lose precision. Falls back to the default decimal mapping
        // when the selector isn't a column-backed Decimal (e.g. Sum(r => r.Qty * r.Price)).
        string decimalInner;
        RelationalTypeMapping? baseMapping;
        if (argument?.TypeMapping is { StoreType: string sourceStoreType }
            && sourceStoreType.Contains("Decimal", StringComparison.OrdinalIgnoreCase))
        {
            decimalInner = sourceStoreType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase)
                ? sourceStoreType.Substring("Nullable(".Length, sourceStoreType.Length - "Nullable(".Length - 1)
                : sourceStoreType;
            baseMapping = argument.TypeMapping;
        }
        else
        {
            var fallback = _typeMappingSource.FindMapping(typeof(decimal));
            if (fallback is null)
            {
                return null;
            }
            decimalInner = fallback.StoreType;
            baseMapping = fallback;
        }

        var targetStore = nullableTarget ? $"Nullable({decimalInner})" : decimalInner;
        return baseMapping.WithStoreTypeAndSize(targetStore, baseMapping.Size);
    }

    /// <summary>
    /// Upgrades an If combinator function name to its OrNullIf variant for aggregates that have one.
    /// Only sum/avg/min/max support OrNull; uniq/any/etc. keep their base name.
    /// </summary>
    private static string UpgradeToOrNullIf(string functionName) => functionName switch
    {
        "sumIf" => "sumOrNullIf",
        "avgIf" => "avgOrNullIf",
        "minIf" => "minOrNullIf",
        "maxIf" => "maxOrNullIf",
        _ => functionName
    };

    /// <summary>
    /// Translates two-selector If combinators like argMaxIf(arg, val, condition).
    /// </summary>
    private SqlExpression? TranslateTwoArgIfCombinator(
        string functionName,
        IReadOnlyList<SqlExpression> arguments,
        Type returnType)
    {
        // Pattern: ArgMaxIf(source, argSelector, valSelector, predicate) -> [arg, val, pred]
        if (arguments.Count < 3)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            functionName,
            [arguments[0], arguments[1], arguments[2]],
            nullable: true,
            argumentsPropagateNullability: [false, false, false],
            returnType);
    }

    /// <summary>
    /// Translates parametric-level If combinators like quantileTDigestIf(level)(column, condition).
    /// </summary>
    private SqlExpression? TranslateParametricIfCombinator(
        string functionName,
        IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantileXxxIf(source, level, selector, predicate) -> [selector, predicate] with level in name
        if (arguments.Count < 3)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];
        var predicateArg = arguments[2];

        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"{functionName}({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            typeof(double));
    }

    /// <summary>
    /// Translates quantileDDIf(relative_accuracy, level)(column, condition).
    /// </summary>
    private SqlExpression? TranslateQuantileDDIf(IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantileDDIf(source, relativeAccuracy, level, selector, predicate)
        if (arguments.Count < 4)
        {
            return null;
        }

        var accuracyArg = arguments[0];
        var levelArg = arguments[1];
        var selectorArg = arguments[2];
        var predicateArg = arguments[3];

        if (accuracyArg is not SqlConstantExpression accuracyConstant || accuracyConstant.Value is not double accuracy)
        {
            return null;
        }

        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        var accuracyStr = accuracy.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var levelStr = level.ToString(System.Globalization.CultureInfo.InvariantCulture);

        return _sqlExpressionFactory.Function(
            $"quantileDDIf({accuracyStr}, {levelStr})",
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            typeof(double));
    }

    /// <summary>
    /// Translates multi-quantile If combinators like quantilesIf(l1, l2, ...)(column, condition).
    /// </summary>
    private SqlExpression? TranslateMultiQuantileIf(string functionName, IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantilesIf(source, levels[], selector, predicate)
        if (arguments.Count < 3)
        {
            return null;
        }

        var levelsArg = arguments[0];
        var selectorArg = arguments[1];
        var predicateArg = arguments[2];

        if (levelsArg is not SqlConstantExpression levelsConstant || levelsConstant.Value is not double[] levels)
        {
            return null;
        }

        var levelsStr = string.Join(", ", levels.Select(l => l.ToString(System.Globalization.CultureInfo.InvariantCulture)));

        return _sqlExpressionFactory.Function(
            $"{functionName}({levelsStr})",
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            typeof(double[]));
    }

    /// <summary>
    /// Translates topKIf(k)(column, condition).
    /// </summary>
    private SqlExpression? TranslateTopKIf(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        // Pattern: TopKIf(source, k, selector, predicate)
        if (arguments.Count < 3)
        {
            return null;
        }

        var kArg = arguments[0];
        var selectorArg = arguments[1];
        var predicateArg = arguments[2];

        if (kArg is not SqlConstantExpression kConstant || kConstant.Value is not int k)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"topKIf({k})",
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            returnType);
    }

    /// <summary>
    /// Translates topKWeightedIf(k)(column, weight, condition).
    /// </summary>
    private SqlExpression? TranslateTopKWeightedIf(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        // Pattern: TopKWeightedIf(source, k, selector, weightSelector, predicate)
        if (arguments.Count < 4)
        {
            return null;
        }

        var kArg = arguments[0];
        var selectorArg = arguments[1];
        var weightArg = arguments[2];
        var predicateArg = arguments[3];

        if (kArg is not SqlConstantExpression kConstant || kConstant.Value is not int k)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"topKWeightedIf({k})",
            [selectorArg, weightArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false, false],
            returnType);
    }

    /// <summary>
    /// Translates groupArrayIf(column, condition) or groupArrayIf(maxSize)(column, condition).
    /// </summary>
    private SqlExpression? TranslateGroupArrayIf(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        // Overload 1: GroupArrayIf(source, selector, predicate) -> [selector, predicate]
        if (arguments.Count == 2)
        {
            return _sqlExpressionFactory.Function(
                "groupArrayIf",
                [arguments[0], arguments[1]],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType);
        }

        // Overload 2: GroupArrayIf(source, maxSize, selector, predicate)
        if (arguments.Count >= 3)
        {
            var maxSizeArg = arguments[0];
            var selectorArg = arguments[1];
            var predicateArg = arguments[2];

            if (maxSizeArg is SqlConstantExpression maxSizeConstant && maxSizeConstant.Value is int maxSize)
            {
                return _sqlExpressionFactory.Function(
                    $"groupArrayIf({maxSize})",
                    [selectorArg, predicateArg],
                    nullable: true,
                    argumentsPropagateNullability: [false, false],
                    returnType);
            }
        }

        return null;
    }

    /// <summary>
    /// Translates groupUniqArrayIf(column, condition) or groupUniqArrayIf(maxSize)(column, condition).
    /// </summary>
    private SqlExpression? TranslateGroupUniqArrayIf(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        if (arguments.Count == 2)
        {
            return _sqlExpressionFactory.Function(
                "groupUniqArrayIf",
                [arguments[0], arguments[1]],
                nullable: true,
                argumentsPropagateNullability: [false, false],
                returnType);
        }

        if (arguments.Count >= 3)
        {
            var maxSizeArg = arguments[0];
            var selectorArg = arguments[1];
            var predicateArg = arguments[2];

            if (maxSizeArg is SqlConstantExpression maxSizeConstant && maxSizeConstant.Value is int maxSize)
            {
                return _sqlExpressionFactory.Function(
                    $"groupUniqArrayIf({maxSize})",
                    [selectorArg, predicateArg],
                    nullable: true,
                    argumentsPropagateNullability: [false, false],
                    returnType);
            }
        }

        return null;
    }

    /// <summary>
    /// Translates quantileDD(relative_accuracy, level)(column) - two parametric args.
    /// </summary>
    private SqlExpression? TranslateQuantileDD(IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantileDD(source, relativeAccuracy, level, selector)
        // - relativeAccuracy is arguments[0], level is arguments[1], selector result is arguments[2]
        if (arguments.Count < 3)
        {
            return null;
        }

        var accuracyArg = arguments[0];
        var levelArg = arguments[1];
        var selectorArg = arguments[2];

        if (accuracyArg is not SqlConstantExpression accuracyConstant || accuracyConstant.Value is not double accuracy)
        {
            return null;
        }

        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        var accuracyStr = accuracy.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var levelStr = level.ToString(System.Globalization.CultureInfo.InvariantCulture);

        return _sqlExpressionFactory.Function(
            $"quantileDD({accuracyStr}, {levelStr})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(double));
    }

    /// <summary>
    /// Translates parametric quantile variants like quantileTDigest(level)(column).
    /// </summary>
    private SqlExpression? TranslateParametricQuantile(string functionName, IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantileXxx(source, level, selector) - level is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];

        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"{functionName}({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(double));
    }

    /// <summary>
    /// Translates multi-quantile functions like quantiles(0.5, 0.9, 0.99)(column).
    /// </summary>
    private SqlExpression? TranslateMultiQuantile(string functionName, IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: Quantiles(source, levels[], selector) - levels is arguments[0], selector result is arguments[1]
        if (arguments.Count < 2)
        {
            return null;
        }

        var levelsArg = arguments[0];
        var selectorArg = arguments[1];

        if (levelsArg is not SqlConstantExpression levelsConstant || levelsConstant.Value is not double[] levels)
        {
            return null;
        }

        var levelsStr = string.Join(", ", levels.Select(l => l.ToString(System.Globalization.CultureInfo.InvariantCulture)));

        return _sqlExpressionFactory.Function(
            $"{functionName}({levelsStr})",
            [selectorArg],
            nullable: true,
            argumentsPropagateNullability: [false],
            typeof(double[]));
    }

    /// <summary>
    /// Translates topKWeighted(k)(column, weight) - parametric with two arguments.
    /// </summary>
    private SqlExpression? TranslateTopKWeighted(IReadOnlyList<SqlExpression> arguments, Type returnType)
    {
        // Pattern: TopKWeighted(source, k, selector, weightSelector) - k is arguments[0], selector is arguments[1], weight is arguments[2]
        if (arguments.Count < 3)
        {
            return null;
        }

        var kArg = arguments[0];
        var selectorArg = arguments[1];
        var weightArg = arguments[2];

        if (kArg is not SqlConstantExpression kConstant || kConstant.Value is not int k)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"topKWeighted({k})",
            [selectorArg, weightArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            returnType);
    }

    /// <summary>
    /// Translates quantileIf(level)(column, condition) - parametric quantile with If combinator.
    /// </summary>
    private SqlExpression? TranslateQuantileIf(IReadOnlyList<SqlExpression> arguments)
    {
        // Pattern: QuantileIf(source, level, selector, predicate) - level is arguments[0], selector is arguments[1], predicate is arguments[2]
        if (arguments.Count < 3)
        {
            return null;
        }

        var levelArg = arguments[0];
        var selectorArg = arguments[1];
        var predicateArg = arguments[2];

        if (levelArg is not SqlConstantExpression levelConstant || levelConstant.Value is not double level)
        {
            return null;
        }

        return _sqlExpressionFactory.Function(
            $"quantileIf({level.ToString(System.Globalization.CultureInfo.InvariantCulture)})",
            [selectorArg, predicateArg],
            nullable: true,
            argumentsPropagateNullability: [false, false],
            typeof(double));
    }

    /// <summary>
    /// Extracts the real merge function from a
    /// <see cref="Expressions.ClickHouseMergeSentinelExpression"/> planted by the preprocessor.
    /// Wraps the emitted merge in a ClickHouse cast when the user's declared CLR return type
    /// doesn't match what ClickHouse natively returns — e.g. <c>countMerge</c> / <c>uniqMerge</c>
    /// return <c>UInt64</c> but the user may declare <c>long</c>.
    /// </summary>
    private SqlExpression TranslateMergeSentinel(
        Expressions.ClickHouseMergeSentinelExpression sentinel,
        Type returnType)
    {
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        string functionName = sentinel.FunctionName;

        // Decide whether the parametric float is for the `fn(k)(col)` or `fn(0.5)(col)` form.
        // Int-parametric (TopK) was stored as double; we detect via integer-valued doubles.
        if (sentinel.MergeParameter is double p)
        {
            functionName = p == Math.Floor(p) && !double.IsInfinity(p)
                ? $"{functionName}({((long)p).ToString(inv)})"
                : $"{functionName}({p.ToString(inv)})";
        }
        else if (sentinel.Parameters is { Count: > 0 } ps)
        {
            functionName = $"{functionName}({string.Join(", ", ps.Select(x => x.ToString(inv)))})";
        }

        SqlExpression[] funcArgs = sentinel.ThirdArg is not null
            ? [sentinel.StateColumn, sentinel.SecondArg!, sentinel.ThirdArg]
            : sentinel.SecondArg is null
                ? [sentinel.StateColumn]
                : [sentinel.StateColumn, sentinel.SecondArg];
        var merge = _sqlExpressionFactory.Function(
            functionName,
            funcArgs,
            nullable: true,
            argumentsPropagateNullability: Enumerable.Repeat(false, funcArgs.Length).ToArray(),
            returnType);

        // Wrap in a ClickHouse cast when the native ClickHouse return type
        // differs from the user's declared CLR type. For scalars: countMerge /
        // uniqMerge return UInt64 but the user may declare long. For arrays:
        // quantilesTDigest returns Array(Float32) even with Float64 input,
        // so a property declared as double[] must be cast or the driver's
        // GetFieldValue<double[]> throws Single[] → Double[] InvalidCastException.
        if (returnType.IsArray && returnType != typeof(byte[]))
        {
            var elementCh = ClickHouseElementTypeFor(returnType.GetElementType());
            if (elementCh is not null)
            {
                return _sqlExpressionFactory.Function(
                    "CAST",
                    [merge, _sqlExpressionFactory.Constant($"Array({elementCh})")],
                    nullable: true,
                    argumentsPropagateNullability: [false, false],
                    returnType);
            }
            return merge;
        }
        var castFn = ClickHouseCastFunctionFor(returnType);
        return castFn is null
            ? merge
            : _sqlExpressionFactory.Function(
                castFn,
                [merge],
                nullable: true,
                argumentsPropagateNullability: [false],
                returnType);
    }

    private static string? ClickHouseElementTypeFor(Type? clrElement) => clrElement?.Name switch
    {
        "Int64" => "Int64",
        "Int32" => "Int32",
        "Int16" => "Int16",
        "SByte" => "Int8",
        "UInt64" => "UInt64",
        "UInt32" => "UInt32",
        "UInt16" => "UInt16",
        "Byte" => "UInt8",
        "Single" => "Float32",
        "Double" => "Float64",
        "Boolean" => "UInt8",
        "String" => "String",
        _ => null,
    };

    private static string? ClickHouseCastFunctionFor(Type t)
    {
        var actual = Nullable.GetUnderlyingType(t) ?? t;
        return actual switch
        {
            _ when actual == typeof(long) => "toInt64",
            _ when actual == typeof(ulong) => "toUInt64",
            _ when actual == typeof(int) => "toInt32",
            _ when actual == typeof(uint) => "toUInt32",
            _ when actual == typeof(short) => "toInt16",
            _ when actual == typeof(ushort) => "toUInt16",
            _ when actual == typeof(sbyte) => "toInt8",
            _ when actual == typeof(byte) => "toUInt8",
            _ when actual == typeof(double) => "toFloat64",
            _ when actual == typeof(float) => "toFloat32",
            _ => null,
        };
    }
}

/// <summary>
/// Provides aggregate method call translator for ClickHouse.
/// </summary>
public class ClickHouseAggregateMethodCallTranslatorProvider : IAggregateMethodCallTranslatorProvider
{
    private readonly ClickHouseAggregateMethodCallTranslator _translator;

    public ClickHouseAggregateMethodCallTranslatorProvider(
        ISqlExpressionFactory sqlExpressionFactory,
        IRelationalTypeMappingSource typeMappingSource)
    {
        _translator = new ClickHouseAggregateMethodCallTranslator(
            (ClickHouseSqlExpressionFactory)sqlExpressionFactory,
            typeMappingSource);
    }

    public SqlExpression? Translate(
        IModel model,
        MethodInfo method,
        EnumerableExpression source,
        IReadOnlyList<SqlExpression> arguments,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        return _translator.Translate(model, method, source, arguments, logger);
    }
}
