using System.Reflection;
using EF.CH.Query.Internal.Expressions;
using EF.CH.Storage.Internal.TypeMappings;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;

namespace EF.CH.Query.Internal.Translators;

/// <summary>
/// Translates member access on properties configured with <c>HasTypedJson&lt;T&gt;()</c>
/// into ClickHouse JSON subcolumn syntax (<c>"column"."member"</c>).
/// </summary>
/// <remarks>
/// When the EF.CH model has a property mapped via <c>HasTypedJson&lt;OrderMetadata&gt;()</c>,
/// a LINQ expression like <c>o.Metadata.CustomerName</c> reaches this translator with
/// <c>instance</c> resolving to the JSON column (typed as <c>OrderMetadata</c>) and
/// <c>member</c> being the POCO's property. We emit a single-segment
/// <see cref="ClickHouseJsonPathExpression"/> that the SQL generator renders as
/// <c>"Metadata"."CustomerName"</c> — ClickHouse's native typed-subcolumn syntax.
///
/// Without this translator the LINQ expression falls back to client-side evaluation
/// (or throws "could not be translated"), defeating the purpose of typed JSON.
/// </remarks>
public class ClickHouseJsonMemberTranslator : IMemberTranslator
{
    private readonly ClickHouseSqlExpressionFactory _sqlExpressionFactory;

    public ClickHouseJsonMemberTranslator(ClickHouseSqlExpressionFactory sqlExpressionFactory)
    {
        _sqlExpressionFactory = sqlExpressionFactory;
    }

    public SqlExpression? Translate(
        SqlExpression? instance,
        MemberInfo member,
        Type returnType,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
    {
        if (instance is null
            || instance.TypeMapping is not ClickHouseJsonTypeMapping jsonMapping
            || member.DeclaringType is null)
        {
            return null;
        }

        // Only intercept access on the POCO the column was declared with — bare
        // JsonElement / JsonDocument columns route through ClickHouseJsonMethodTranslator
        // via the explicit GetPath<T>(...) extension.
        if (jsonMapping.ClrType != member.DeclaringType)
        {
            return null;
        }

        var resultMapping = _sqlExpressionFactory.TypeMappingSource.FindMapping(returnType);
        return new ClickHouseJsonPathExpression(
            instance,
            new[] { member.Name },
            arrayIndices: null,
            returnType,
            resultMapping);
    }
}
