using System.Collections;
using System.Data;
using System.Data.Common;
using System.Text;
using Microsoft.EntityFrameworkCore.Storage;

namespace EF.CH.Storage.Internal.TypeMappings;

/// <summary>
/// Type mapping for ClickHouse Array(T) type.
/// Maps to .NET T[] or List&lt;T&gt; types.
/// </summary>
/// <remarks>
/// ClickHouse arrays are 1-indexed and use the syntax: Array(ElementType).
/// Literal format: [element1, element2, ...]
/// </remarks>
public class ClickHouseArrayTypeMapping : RelationalTypeMapping
{
    /// <summary>
    /// The type mapping for the array element type.
    /// </summary>
    public RelationalTypeMapping ElementMapping { get; }

    public ClickHouseArrayTypeMapping(
        Type clrType,
        RelationalTypeMapping elementMapping)
        : base(new RelationalTypeMappingParameters(
            new CoreTypeMappingParameters(clrType),
            $"Array({elementMapping.StoreType})",
            StoreTypePostfix.None,
            System.Data.DbType.Object))
    {
        ElementMapping = elementMapping;
    }

    protected ClickHouseArrayTypeMapping(
        RelationalTypeMappingParameters parameters,
        RelationalTypeMapping elementMapping)
        : base(parameters)
    {
        ElementMapping = elementMapping;
    }

    protected override RelationalTypeMapping Clone(RelationalTypeMappingParameters parameters)
        => new ClickHouseArrayTypeMapping(parameters, ElementMapping);

    /// <summary>
    /// Binds an array parameter, recursing the element type mapping's value converter so the
    /// driver receives the provider-type array (e.g. <c>string[]</c> for an enum element
    /// type) rather than the source-type array, which <c>ClickHouse.Driver</c>'s
    /// <c>TypeConverter.ToClickHouseType</c> can't introspect for user-defined enums.
    /// </summary>
    /// <remarks>
    /// EF Core invokes the value converter for single-value parameter binding but does not
    /// recurse it into collections — so <c>r.Status == Status.Active</c> works while
    /// <c>arr.Contains(r.Status)</c> blows up at the driver layer once the IN clause is
    /// rewritten to <c>has(@arr, Status)</c>. Falls through to the base behaviour when no
    /// element converter is registered.
    /// </remarks>
    public override DbParameter CreateParameter(
        DbCommand command,
        string name,
        object? value,
        bool? nullable = null,
        ParameterDirection direction = ParameterDirection.Input)
    {
        if (value is not null and not DBNull
            && ElementMapping.Converter is { } converter
            && value is IEnumerable source)
        {
            var providerType = converter.ProviderClrType;
            var buffer = new List<object?>();
            foreach (var element in source)
            {
                buffer.Add(element is null ? null : converter.ConvertToProvider(element));
            }

            var converted = Array.CreateInstance(providerType, buffer.Count);
            for (var i = 0; i < buffer.Count; i++)
            {
                converted.SetValue(buffer[i], i);
            }

            value = converted;
        }

        return base.CreateParameter(command, name, value, nullable, direction);
    }

    /// <summary>
    /// Generates a SQL literal for an array value.
    /// Format: [element1, element2, ...]
    /// </summary>
    protected override string GenerateNonNullSqlLiteral(object value)
    {
        var builder = new StringBuilder();
        builder.Append('[');

        var first = true;
        foreach (var element in (IEnumerable)value)
        {
            if (!first)
            {
                builder.Append(", ");
            }
            first = false;

            if (element is null)
            {
                builder.Append("NULL");
            }
            else
            {
                builder.Append(ElementMapping.GenerateSqlLiteral(element));
            }
        }

        builder.Append(']');
        return builder.ToString();
    }
}
