using System.Data.Common;
using System.Text;
using ClickHouse.Driver.ADO.Parameters;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace EF.CH.Infrastructure;

/// <summary>
/// Rewrites bare <c>pN</c> identifiers in a <see cref="DbCommand.CommandText"/> into
/// ClickHouse's required <c>{pN:Type}</c> placeholder form just before execution.
/// </summary>
/// <remarks>
/// <para>
/// EF Core's compiled raw-SQL pipeline (<c>FromSqlRaw</c>, <c>FromSqlInterpolated</c>,
/// <c>FromSql</c>, <c>ExecuteSqlRaw</c>, <c>ExecuteSqlInterpolated</c>, and EF.Functions raw
/// fragments) substitutes positional <c>{0}</c> placeholders with the parameter names
/// produced by <see cref="Storage.Internal.ClickHouseSqlGenerationHelper.GenerateParameterName(string)"/>
/// — that helper returns the bare name (e.g. <c>p0</c>) because EF Core's substitution
/// API has no slot for type information at the call site. ClickHouse then rejects the
/// resulting SQL with <c>UNKNOWN_IDENTIFIER 'p0'</c>: its parameterised-SQL syntax
/// requires <c>{name:Type}</c> with the type baked into the placeholder.
/// </para>
/// <para>
/// Regular LINQ goes through <c>ClickHouseQuerySqlGenerator.VisitSqlParameter</c> which
/// already emits the typed form, so its SQL contains <c>{p0:Type}</c> and is left
/// alone by this interceptor (the walk skips existing brace-bounded placeholders).
/// </para>
/// <para>
/// The rewrite uses <see cref="ClickHouseDbParameter.QueryForm"/> to produce the typed
/// placeholder so we reuse the driver's own type inference rather than re-deriving the
/// ClickHouse type from <see cref="DbParameter.DbType"/> / <see cref="DbParameter.Value"/>.
/// </para>
/// </remarks>
public sealed class ClickHouseFromSqlPlaceholderInterceptor : DbCommandInterceptor
{
    /// <inheritdoc />
    public override InterceptionResult<DbDataReader> ReaderExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<DbDataReader> result)
    {
        Rewrite(command);
        return base.ReaderExecuting(command, eventData, result);
    }

    /// <inheritdoc />
    public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<DbDataReader> result,
        CancellationToken cancellationToken = default)
    {
        Rewrite(command);
        return base.ReaderExecutingAsync(command, eventData, result, cancellationToken);
    }

    /// <inheritdoc />
    public override InterceptionResult<int> NonQueryExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<int> result)
    {
        Rewrite(command);
        return base.NonQueryExecuting(command, eventData, result);
    }

    /// <inheritdoc />
    public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        Rewrite(command);
        return base.NonQueryExecutingAsync(command, eventData, result, cancellationToken);
    }

    /// <inheritdoc />
    public override InterceptionResult<object> ScalarExecuting(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<object> result)
    {
        Rewrite(command);
        return base.ScalarExecuting(command, eventData, result);
    }

    /// <inheritdoc />
    public override ValueTask<InterceptionResult<object>> ScalarExecutingAsync(
        DbCommand command,
        CommandEventData eventData,
        InterceptionResult<object> result,
        CancellationToken cancellationToken = default)
    {
        Rewrite(command);
        return base.ScalarExecutingAsync(command, eventData, result, cancellationToken);
    }

    private static void Rewrite(DbCommand command)
    {
        if (command.Parameters.Count == 0)
        {
            return;
        }

        Dictionary<string, string>? forms = null;
        foreach (DbParameter dp in command.Parameters)
        {
            var queryForm = TryGetQueryForm(dp);
            if (queryForm is null)
            {
                continue;
            }
            forms ??= new Dictionary<string, string>(StringComparer.Ordinal);
            forms[dp.ParameterName] = queryForm;
        }

        if (forms is null)
        {
            return;
        }

        var sql = command.CommandText;
        var rewritten = SubstituteBareIdentifiers(sql, forms);
        if (!ReferenceEquals(rewritten, sql))
        {
            command.CommandText = rewritten;
        }
    }

    private static string? TryGetQueryForm(DbParameter dp)
    {
        if (dp is ClickHouseDbParameter chp)
        {
            return chp.QueryForm;
        }

        // Non-driver parameter (rare; can happen if user adds parameters via
        // a generic DbParameter). Wrap to reuse the driver's QueryForm logic.
        try
        {
            var temp = new ClickHouseDbParameter
            {
                ParameterName = dp.ParameterName,
                Value = dp.Value,
                DbType = dp.DbType,
            };
            return temp.QueryForm;
        }
        catch
        {
            return null;
        }
    }

    /// <summary>
    /// Walks <paramref name="sql"/> and replaces every bare identifier that appears as a key
    /// in <paramref name="forms"/> with the corresponding form (e.g. <c>{p0:String}</c>).
    /// Skips string literals (<c>'…'</c>), delimited identifiers (<c>"…"</c>, <c>`…`</c>),
    /// single-line (<c>-- …</c>) and block (<c>/* … */</c>) comments, and existing
    /// brace-bounded placeholders (<c>{…}</c>) to remain idempotent.
    /// </summary>
    /// <remarks>
    /// Exposed as <c>internal</c> for unit testing of the walking algorithm — the public
    /// interceptor surface uses it via <see cref="Rewrite"/>.
    /// </remarks>
    internal static string SubstituteBareIdentifiers(string sql, IReadOnlyDictionary<string, string> forms)
    {
        // Quick reject — if no parameter name appears anywhere, skip the walk.
        var anyMatch = false;
        foreach (var name in forms.Keys)
        {
            if (sql.Contains(name, StringComparison.Ordinal))
            {
                anyMatch = true;
                break;
            }
        }
        if (!anyMatch)
        {
            return sql;
        }

        var sb = new StringBuilder(sql.Length + 32);
        var i = 0;
        var n = sql.Length;
        var rewrote = false;

        while (i < n)
        {
            var c = sql[i];

            // Single-quoted string literal: skip until closing ' (CH uses \\ escapes).
            if (c == '\'')
            {
                sb.Append(c);
                i++;
                while (i < n)
                {
                    if (sql[i] == '\\' && i + 1 < n)
                    {
                        sb.Append(sql[i]);
                        sb.Append(sql[i + 1]);
                        i += 2;
                        continue;
                    }
                    sb.Append(sql[i]);
                    if (sql[i] == '\'')
                    {
                        i++;
                        break;
                    }
                    i++;
                }
                continue;
            }

            // Double-quoted identifier
            if (c == '"')
            {
                sb.Append(c);
                i++;
                while (i < n)
                {
                    sb.Append(sql[i]);
                    if (sql[i] == '"')
                    {
                        i++;
                        break;
                    }
                    i++;
                }
                continue;
            }

            // Backtick-delimited identifier
            if (c == '`')
            {
                sb.Append(c);
                i++;
                while (i < n)
                {
                    sb.Append(sql[i]);
                    if (sql[i] == '`')
                    {
                        i++;
                        break;
                    }
                    i++;
                }
                continue;
            }

            // Single-line comment -- ...
            if (c == '-' && i + 1 < n && sql[i + 1] == '-')
            {
                while (i < n && sql[i] != '\n')
                {
                    sb.Append(sql[i]);
                    i++;
                }
                continue;
            }

            // Block comment /* ... */
            if (c == '/' && i + 1 < n && sql[i + 1] == '*')
            {
                sb.Append(sql[i]);
                sb.Append(sql[i + 1]);
                i += 2;
                while (i < n)
                {
                    if (i + 1 < n && sql[i] == '*' && sql[i + 1] == '/')
                    {
                        sb.Append("*/");
                        i += 2;
                        break;
                    }
                    sb.Append(sql[i]);
                    i++;
                }
                continue;
            }

            // Already-typed placeholder {pN:Type} — preserve verbatim.
            if (c == '{')
            {
                while (i < n)
                {
                    sb.Append(sql[i]);
                    if (sql[i] == '}')
                    {
                        i++;
                        break;
                    }
                    i++;
                }
                continue;
            }

            // Identifier-like sequence: matches bare pN we may need to rewrite.
            if (IsIdentifierStart(c))
            {
                var start = i;
                i++;
                while (i < n && IsIdentifierPart(sql[i]))
                {
                    i++;
                }
                var token = sql.AsSpan(start, i - start);
                if (forms.TryGetValue(token.ToString(), out var form))
                {
                    sb.Append(form);
                    rewrote = true;
                }
                else
                {
                    sb.Append(token);
                }
                continue;
            }

            sb.Append(c);
            i++;
        }

        return rewrote ? sb.ToString() : sql;
    }

    private static bool IsIdentifierStart(char c) => char.IsLetter(c) || c == '_';

    private static bool IsIdentifierPart(char c) => char.IsLetterOrDigit(c) || c == '_';
}
