using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using EF.CH.Metadata;
using EF.CH.Query.Internal.Expressions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace EF.CH.Query.Internal;

/// <summary>
/// Processes SQL nullability for ClickHouse, handling custom table expressions like ClickHouseTableModifierExpression
/// and rewriting null comparisons for defaultForNull-default columns.
/// </summary>
public class ClickHouseSqlNullabilityProcessor : SqlNullabilityProcessor
{
    /// <summary>
    /// Thread-local storage for defaultForNull mappings during query processing.
    /// Key: ColumnName (simplified approach - assumes unique column names for defaultForNull properties)
    /// Value: defaultForNull value
    /// </summary>
    private static readonly AsyncLocal<Dictionary<string, object>?> DefaultForNullMappings = new();

    private readonly ISqlExpressionFactory _sqlExpressionFactory;
    private readonly IRelationalTypeMappingSource _typeMappingSource;

    public ClickHouseSqlNullabilityProcessor(
        RelationalParameterBasedSqlProcessorDependencies dependencies,
        RelationalParameterBasedSqlProcessorParameters parameters)
        : base(dependencies, parameters)
    {
        _sqlExpressionFactory = dependencies.SqlExpressionFactory;
        _typeMappingSource = dependencies.TypeMappingSource;
    }

    /// <summary>
    /// Sets the defaultForNull mappings for the current query processing context.
    /// Called by ClickHouseQueryTranslationPostprocessor before SQL processing.
    /// </summary>
    /// <remarks>
    /// This uses column names as keys. If you have multiple tables with the same
    /// column name but different defaultForNull configurations, consider using unique column names.
    /// </remarks>
    public static void SetDefaultForNullMappings(IModel model)
    {
        var mappings = new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase);

        foreach (var entityType in model.GetEntityTypes())
        {
            var tableName = entityType.GetTableName();
            if (tableName == null) continue;

            foreach (var property in entityType.GetProperties())
            {
                var defaultForNull = property.FindAnnotation(ClickHouseAnnotationNames.DefaultForNull)?.Value;
                if (defaultForNull != null)
                {
                    var columnName = property.GetColumnName() ?? property.Name;
                    // Use column name as key (last one wins if duplicates)
                    mappings[columnName] = defaultForNull;
                }
            }
        }

        DefaultForNullMappings.Value = mappings.Count > 0 ? mappings : null;
    }

    /// <summary>
    /// Clears the defaultForNull mappings after query processing.
    /// </summary>
    public static void ClearDefaultForNullMappings()
    {
        DefaultForNullMappings.Value = null;
    }

    /// <summary>
    /// Visits a window function expression, processing its child expressions for nullability.
    /// </summary>
    private ClickHouseWindowFunctionExpression VisitWindowFunction(ClickHouseWindowFunctionExpression windowExpression)
    {
        var changed = false;

        // Visit arguments
        var arguments = new List<SqlExpression>(windowExpression.Arguments.Count);
        foreach (var arg in windowExpression.Arguments)
        {
            var visited = Visit(arg, allowOptimizedExpansion: false, out _);
            changed |= visited != arg;
            arguments.Add(visited);
        }

        // Visit partition by expressions
        var partitionBy = new List<SqlExpression>(windowExpression.PartitionBy.Count);
        foreach (var expr in windowExpression.PartitionBy)
        {
            var visited = Visit(expr, allowOptimizedExpansion: false, out _);
            changed |= visited != expr;
            partitionBy.Add(visited);
        }

        // Visit order by expressions
        var orderBy = new List<OrderingExpression>(windowExpression.OrderBy.Count);
        foreach (var ordering in windowExpression.OrderBy)
        {
            var visitedExpr = Visit(ordering.Expression, allowOptimizedExpansion: false, out _);
            changed |= visitedExpr != ordering.Expression;
            orderBy.Add(visitedExpr != ordering.Expression
                ? new OrderingExpression(visitedExpr, ordering.IsAscending)
                : ordering);
        }

        return changed
            ? windowExpression.Update(arguments, partitionBy, orderBy, windowExpression.Frame)
            : windowExpression;
    }

    /// <summary>
    /// Visits a JSON path expression, processing the column reference for nullability.
    /// </summary>
    private ClickHouseJsonPathExpression VisitJsonPath(ClickHouseJsonPathExpression jsonPathExpression)
    {
        // Visit the column expression
        var visitedColumn = Visit(jsonPathExpression.Column, allowOptimizedExpansion: false, out _);

        return visitedColumn != jsonPathExpression.Column
            ? new ClickHouseJsonPathExpression(
                visitedColumn,
                jsonPathExpression.PathSegments,
                jsonPathExpression.ArrayIndices,
                jsonPathExpression.Type,
                jsonPathExpression.TypeMapping)
            : jsonPathExpression;
    }

    /// <summary>
    /// Visits custom SQL expressions, handling ClickHouse-specific expressions like ClickHouseJsonPathExpression
    /// and ClickHouseWindowFunctionExpression.
    /// </summary>
    protected override SqlExpression VisitCustomSqlExpression(
        SqlExpression sqlExpression,
        bool allowOptimizedExpansion,
        out bool nullable)
    {
        if (sqlExpression is ClickHouseJsonPathExpression jsonPathExpression)
        {
            // JSON path expressions are nullable (the path may not exist)
            nullable = true;
            return VisitJsonPath(jsonPathExpression);
        }

        if (sqlExpression is ClickHouseWindowFunctionExpression windowExpression)
        {
            // Window functions may return null for some functions like lag/lead
            nullable = true;
            return VisitWindowFunction(windowExpression);
        }

        if (sqlExpression is ClickHouseRawSqlExpression rawSqlExpression)
        {
            // Raw SQL fragments are opaque - assume nullable
            nullable = true;
            return rawSqlExpression;
        }

        if (sqlExpression is ClickHouseLambdaExpression lambdaExpression)
        {
            var visitedBody = Visit(lambdaExpression.Body, allowOptimizedExpansion: false, out var bodyNullable);
            nullable = bodyNullable;
            return visitedBody == lambdaExpression.Body
                ? lambdaExpression
                : new ClickHouseLambdaExpression(lambdaExpression.ParameterNames, visitedBody);
        }

        if (sqlExpression is ClickHouseMergeSentinelExpression sentinel)
        {
            // Merge sentinels are pipeline markers; the aggregate translator unwraps
            // them before SQL generation, so the state column inside is what actually
            // matters for nullability.
            var visitedState = Visit(sentinel.StateColumn, allowOptimizedExpansion: false, out var innerNullable);
            var visitedSecond = sentinel.SecondArg is null
                ? null
                : Visit(sentinel.SecondArg, allowOptimizedExpansion: false, out _);
            var visitedThird = sentinel.ThirdArg is null
                ? null
                : Visit(sentinel.ThirdArg, allowOptimizedExpansion: false, out _);
            nullable = innerNullable;
            return visitedState == sentinel.StateColumn
                    && visitedSecond == sentinel.SecondArg
                    && visitedThird == sentinel.ThirdArg
                ? sentinel
                : new ClickHouseMergeSentinelExpression(
                    visitedState, sentinel.FunctionName, sentinel.Type, sentinel.TypeMapping,
                    sentinel.MergeParameter, sentinel.Parameters, visitedSecond, visitedThird);
        }

        return base.VisitCustomSqlExpression(sqlExpression, allowOptimizedExpansion, out nullable);
    }

    /// <summary>
    /// Visits binary expressions, rewriting null comparisons for defaultForNull-default columns.
    /// </summary>
    protected override SqlExpression VisitSqlBinary(
        SqlBinaryExpression sqlBinaryExpression,
        bool allowOptimizedExpansion,
        out bool nullable)
    {
        // Check for null comparison patterns: column == null or column != null
        if (TryRewriteDefaultForNullComparison(sqlBinaryExpression, out var rewritten))
        {
            nullable = false;
            return rewritten;
        }

        return base.VisitSqlBinary(sqlBinaryExpression, allowOptimizedExpansion, out nullable);
    }

    /// <summary>
    /// Visits unary expressions and rewrites unsafe <c>Convert(nullable_operand, non_nullable_target)</c>
    /// shapes so the cast target is <c>Nullable(target)</c>. ClickHouse 25.6 rejects
    /// <c>CAST(NULL, 'Float64')</c> with <c>CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN</c>
    /// (code 349); the Nullable wrap is the safe form.
    /// </summary>
    /// <remarks>
    /// <para>
    /// EF Core's <c>RelationalQueryableMethodTranslatingExpressionVisitor.TranslateAverage</c>
    /// (and a few other framework paths) inject <c>Convert(column, widerType)</c> into the
    /// expression tree before any provider-specific translator runs — e.g. for
    /// <c>Average(r =&gt; r.NullableShort)</c> EF wraps the column in <c>Convert(NullableShort, Int32)</c>
    /// to widen short → int, then the average runs over Int32. The Convert renders as
    /// <c>CAST(col, 'Int32')</c> in SQL, which CH rejects on any NULL row. This catches all
    /// of those framework-injected casts and rewrites them to <c>CAST(col, 'Nullable(Int32)')</c>.
    /// </para>
    /// <para>
    /// Implicit guard: if the Convert target is already a Nullable store type (or a Nullable&lt;T&gt;
    /// CLR type), we don't touch it. Same for non-nullable operands — the unsafe shape requires
    /// both a nullable source and a non-nullable target.
    /// </para>
    /// </remarks>
    protected override SqlExpression VisitSqlUnary(
        SqlUnaryExpression sqlUnaryExpression,
        bool allowOptimizedExpansion,
        out bool nullable)
    {
        var visited = base.VisitSqlUnary(sqlUnaryExpression, allowOptimizedExpansion, out nullable);

        if (visited is SqlUnaryExpression { OperatorType: ExpressionType.Convert } convert
            && convert.TypeMapping is { StoreType: { Length: > 0 } targetStoreType } targetMapping
            && !targetStoreType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase)
            && Nullable.GetUnderlyingType(convert.Type) is null
            && IsNullableOperand(convert.Operand))
        {
            var nullableMapping = targetMapping.WithStoreTypeAndSize(
                $"Nullable({targetStoreType})",
                targetMapping.Size);
            nullable = true;
            return new SqlUnaryExpression(
                ExpressionType.Convert,
                convert.Operand,
                convert.Type,
                nullableMapping);
        }

        return visited;
    }

    private static bool IsNullableOperand(SqlExpression operand)
    {
        if (operand is ColumnExpression { IsNullable: true })
        {
            return true;
        }
        if (operand.TypeMapping?.StoreType is { Length: > 0 } storeType
            && storeType.StartsWith("Nullable(", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
        if (Nullable.GetUnderlyingType(operand.Type) is not null)
        {
            return true;
        }
        return false;
    }

    /// <summary>
    /// Visits an IN expression. For parameterised collection IN (<c>x IN @ids</c>) we
    /// rewrite to <c>has(@ids, x)</c> so an empty array doesn't drop the parameter slot
    /// from the cached SQL. EF Core's base optimisation rewrites empty-collection IN to
    /// a bare <c>1=0</c> short-circuit, which means the cached plan has no <c>{ids:Array}</c>
    /// placeholder — when the next call (sharing the same compiled query) executes with a
    /// non-empty array, ClickHouse rejects with <c>UNKNOWN_QUERY_PARAMETER</c> because
    /// the SQL references a substitution that was never registered.
    /// </summary>
    /// <remarks>
    /// ClickHouse's <c>has(array, element)</c> evaluates <c>has([], x) = false</c> safely,
    /// so the empty case still returns zero rows. Constant-collection IN
    /// (<c>x IN (1, 2, 3)</c>) and subquery IN go through the base implementation
    /// unchanged.
    /// </remarks>
    protected override SqlExpression VisitIn(
        InExpression inExpression,
        bool allowOptimizedExpansion,
        out bool nullable)
    {
        ArgumentNullException.ThrowIfNull(inExpression);

        if (inExpression.ValuesParameter is { } valuesParameter)
        {
            var elementType = GetCollectionElementType(valuesParameter.Type);
            if (elementType is not null && NeedsInlineArrayExpansion(elementType))
            {
                return InlineExpandArrayParameter(
                    inExpression, valuesParameter, elementType, out nullable);
            }

            var item = Visit(inExpression.Item, allowOptimizedExpansion: false, out var itemNullable);

            // has(array, item) — ClickHouse evaluates this against the bound parameter
            // verbatim, so an empty array returns false for every row without short-
            // circuiting away the parameter substitution. NOT IN is represented in
            // EF Core 10 by wrapping the whole expression in a Not, so we don't have
            // a negation flag to handle here.
            nullable = itemNullable;
            return _sqlExpressionFactory.Function(
                "has",
                new SqlExpression[] { valuesParameter, item },
                nullable: itemNullable,
                argumentsPropagateNullability: new[] { false, true },
                typeof(bool));
        }

        return base.VisitIn(inExpression, allowOptimizedExpansion, out nullable);
    }

    /// <summary>
    /// Rewrites <c>x IN @arr</c> into <c>has([literal0, literal1, …], x)</c> for element
    /// types that <c>ClickHouse.Driver</c> can't bind correctly as an <c>Array(T)</c>
    /// parameter. The array is emitted as a <see cref="SqlConstantExpression"/> whose
    /// type mapping is our <see cref="EF.CH.Storage.Internal.TypeMappings.ClickHouseArrayTypeMapping"/>,
    /// so per-element formatting goes through the element type mapping's
    /// <c>GenerateSqlLiteral</c> — which produces the correct CH-native literal
    /// (<c>toDateTime64('…', 3)</c>, <c>NULL</c>-aware nullables, etc.).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Two driver-side gaps motivate this:
    /// </para>
    /// <list type="bullet">
    ///   <item><c>DateTime[]</c> / <c>DateTimeOffset[]</c>: the driver formats each
    ///     element with 7-digit fractional precision (.NET default
    ///     <c>"yyyy-MM-dd HH:mm:ss.fffffff"</c>) and CH's
    ///     <c>Array(DateTime64(3))</c> parser rejects anything past 3 digits with
    ///     <c>CANNOT_READ_ARRAY_FROM_TEXT</c>.</item>
    ///   <item><c>Nullable&lt;T&gt;[]</c>: the driver marshals the .NET runtime
    ///     <c>Nullable&lt;T&gt;</c> struct verbatim — producing
    ///     <c>Array(Tuple(HasValue Bool, Value T))</c> — and CH then can't find
    ///     a common type between that and the <c>Nullable(T)</c> column it's
    ///     compared against.</item>
    /// </list>
    /// <para>
    /// <c>ParametersCacheDecorator.GetAndDisableCaching()</c> reads the values and
    /// disables compiled-query caching for this query. That's an acceptable cost —
    /// IN clauses over these element types are rare, and the alternative is wrong
    /// results / hard server errors.
    /// </para>
    /// </remarks>
    private SqlExpression InlineExpandArrayParameter(
        InExpression inExpression,
        SqlParameterExpression valuesParameter,
        Type elementType,
        out bool nullable)
    {
        var item = Visit(inExpression.Item, allowOptimizedExpansion: false, out var itemNullable);

        var parameters = ParametersDecorator.GetAndDisableCaching();
        parameters.TryGetValue(valuesParameter.Name, out var arrayValue);

        // Empty array → false. Match the semantics of `has([], x) = false` without
        // emitting any literal at all.
        if (arrayValue is null
            || (arrayValue is System.Collections.ICollection collection && collection.Count == 0))
        {
            nullable = false;
            return _sqlExpressionFactory.Constant(false);
        }

        var arrayMapping = _typeMappingSource.FindMapping(valuesParameter.Type);
        if (arrayMapping is null)
        {
            // No type mapping resolved — fall back to the parameter-based path. It
            // will likely still throw at execute time, but at least the shape is
            // identical to what users would get without our inline expansion.
            nullable = itemNullable;
            return _sqlExpressionFactory.Function(
                "has",
                new SqlExpression[] { valuesParameter, item },
                nullable: itemNullable,
                argumentsPropagateNullability: new[] { false, true },
                typeof(bool));
        }

        var arrayConstant = _sqlExpressionFactory.Constant(arrayValue, arrayMapping);

        // Wrap the array constant with an explicit Convert so the SQL becomes
        // `CAST([…], 'Array(DateTime64(3))')` rather than a bare `['…', '…']`
        // literal. ClickHouse infers untyped array literals as `Array(String)`
        // from quoted DateTime literals, which then can't be compared against
        // the column's `DateTime64(3)` element type (`NO_COMMON_TYPE`).
        var castedArray = _sqlExpressionFactory.Convert(
            arrayConstant,
            valuesParameter.Type,
            arrayMapping);

        nullable = itemNullable;
        return _sqlExpressionFactory.Function(
            "has",
            new SqlExpression[] { castedArray, item },
            nullable: itemNullable,
            argumentsPropagateNullability: new[] { false, true },
            typeof(bool));
    }

    private static Type? GetCollectionElementType(Type collectionType)
    {
        if (collectionType.IsArray)
        {
            return collectionType.GetElementType();
        }
        if (collectionType.IsGenericType)
        {
            var def = collectionType.GetGenericTypeDefinition();
            if (def == typeof(List<>)
                || def == typeof(IList<>)
                || def == typeof(ICollection<>)
                || def == typeof(IEnumerable<>)
                || def == typeof(IReadOnlyList<>)
                || def == typeof(IReadOnlyCollection<>))
            {
                return collectionType.GetGenericArguments()[0];
            }
        }
        return null;
    }

    private static bool NeedsInlineArrayExpansion(Type elementType)
    {
        // Nullable<T> elements: the driver marshals the struct layout instead of
        // ClickHouse Nullable(T). Inline-expand so the type mapping's
        // GenerateSqlLiteral emits per-element NULL / value.
        if (Nullable.GetUnderlyingType(elementType) is not null)
        {
            return true;
        }
        // DateTime / DateTimeOffset: driver formats with 7-digit fractional precision,
        // which CH's Array(DateTime64(3)) parser rejects. Inline literals go through
        // ClickHouseDateTimeTypeMapping.GenerateSqlLiteral which uses 3-digit precision.
        //
        // DateOnly / TimeOnly: driver emits date literals without quotes
        // (`[2026-01-02,2026-01-04]`) which CH's Array(Date) parser rejects with
        // CANNOT_PARSE_INPUT_ASSERTION_FAILED (expects `['2026-01-02','2026-01-04']`).
        // Inline literals via the type mapping use the right quoted form.
        return elementType == typeof(DateTime)
            || elementType == typeof(DateTimeOffset)
            || elementType == typeof(DateOnly)
            || elementType == typeof(TimeOnly);
    }

    /// <summary>
    /// Attempts to rewrite a null comparison to a defaultForNull comparison for columns with defaultForNull defaults.
    /// </summary>
    private bool TryRewriteDefaultForNullComparison(
        SqlBinaryExpression expr,
        [NotNullWhen(true)] out SqlExpression? result)
    {
        result = null;

        // Only handle equality and inequality operators
        if (expr.OperatorType is not (ExpressionType.Equal or ExpressionType.NotEqual))
            return false;

        // Check for: column == null, column != null, null == column, null != column
        ColumnExpression? column = null;
        SqlExpression? other = null;

        if (expr.Left is ColumnExpression leftCol)
        {
            column = leftCol;
            other = expr.Right;
        }
        else if (expr.Right is ColumnExpression rightCol)
        {
            column = rightCol;
            other = expr.Left;
        }

        if (column == null)
            return false;

        // Check if the other side is a constant null
        if (other is not SqlConstantExpression { Value: null })
            return false;

        // Look up the defaultForNull value for this column by name
        var defaultForNull = GetDefaultForNullValue(column.Name);
        if (defaultForNull == null)
            return false;

        // Create a constant expression for the defaultForNull value
        var typeMapping = _typeMappingSource.FindMapping(defaultForNull.GetType());
        var defaultForNullConstant = _sqlExpressionFactory.Constant(defaultForNull, typeMapping);

        // Rewrite: column == null → column = defaultForNull
        //          column != null → column <> defaultForNull
        result = expr.OperatorType == ExpressionType.Equal
            ? _sqlExpressionFactory.Equal(column, defaultForNullConstant)
            : _sqlExpressionFactory.NotEqual(column, defaultForNullConstant);

        return true;
    }

    /// <summary>
    /// Gets the defaultForNull value for a column by name if it has a defaultForNull default configured.
    /// </summary>
    /// <remarks>
    /// Used by both the nullability processor for null comparisons and the
    /// aggregate translator for defaultForNull-aware aggregations.
    /// </remarks>
    public static object? GetDefaultForNullValue(string columnName)
    {
        var mappings = DefaultForNullMappings.Value;
        if (mappings == null)
            return null;

        return mappings.TryGetValue(columnName, out var defaultForNull) ? defaultForNull : null;
    }
}
