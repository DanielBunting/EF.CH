using EF.CH.Infrastructure;
using Xunit;

namespace EF.CH.Tests.Sql;

/// <summary>
/// Hardening unit tests for the SQL walker inside
/// <see cref="ClickHouseFromSqlPlaceholderInterceptor"/>. The walker substitutes bare
/// parameter-name identifiers (e.g. <c>p0</c>) with ClickHouse's typed-placeholder form
/// (e.g. <c>{p0:String}</c>) — but only when the identifier is actually a parameter
/// reference, not when it's inside a string literal, comment, delimited identifier, or
/// existing typed placeholder. These tests pin those edge cases so a future refactor
/// of the walker can't silently regress to a regex-style "match everything" rewrite
/// that would be vulnerable to injection or false positives.
/// </summary>
public sealed class ClickHouseFromSqlPlaceholderRewriterTests
{
    private static readonly IReadOnlyDictionary<string, string> StringForms =
        new Dictionary<string, string> { ["p0"] = "{p0:String}" };

    private static readonly IReadOnlyDictionary<string, string> MixedForms =
        new Dictionary<string, string>
        {
            ["p0"] = "{p0:UInt32}",
            ["p1"] = "{p1:String}",
            ["p2"] = "{p2:DateTime}",
        };

    [Fact]
    public void NoParameters_LeavesSqlUntouched()
    {
        const string sql = "SELECT 1";
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            sql, new Dictionary<string, string>());
        Assert.Same(sql, result);
    }

    [Fact]
    public void NoMatchingIdentifier_ReturnsSameInstance()
    {
        // No parameter name appears in the SQL — fast path must not allocate.
        const string sql = "SELECT Id FROM t WHERE Name = 'a'";
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(sql, StringForms);
        Assert.Same(sql, result);
    }

    [Fact]
    public void BarePlaceholder_GetsTypedForm()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT Id FROM t WHERE Name = p0", StringForms);
        Assert.Equal("SELECT Id FROM t WHERE Name = {p0:String}", result);
    }

    [Fact]
    public void MultipleBarePlaceholders_AllRewritten_WithIndividualTypes()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE Id = p0 AND Name = p1 AND Stamp = p2", MixedForms);
        Assert.Equal("WHERE Id = {p0:UInt32} AND Name = {p1:String} AND Stamp = {p2:DateTime}", result);
    }

    [Fact]
    public void SameParameterReusedMultipleTimes_AllOccurrencesRewritten()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE a = p0 OR b = p0", StringForms);
        Assert.Equal("WHERE a = {p0:String} OR b = {p0:String}", result);
    }

    [Fact]
    public void AlreadyTypedPlaceholder_IsLeftAlone()
    {
        // Regular LINQ already emits {p0:String} via VisitSqlParameter; the rewriter
        // must be idempotent and not double-wrap into {{p0:String}:String}.
        const string sql = "WHERE Name = {p0:String}";
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(sql, StringForms);
        Assert.Equal(sql, result);
    }

    [Fact]
    public void MixedTypedAndBare_OnlyTheBareOneIsRewritten()
    {
        var forms = new Dictionary<string, string>
        {
            ["p0"] = "{p0:UInt32}",
            ["p1"] = "{p1:String}",
        };
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE Id = {p0:UInt32} AND Name = p1", forms);
        Assert.Equal("WHERE Id = {p0:UInt32} AND Name = {p1:String}", result);
    }

    [Fact]
    public void StringLiteral_ContainingParameterName_IsNotRewritten()
    {
        // 'p0' is a literal value; only the trailing bare p0 should be rewritten.
        // If the walker confused the two, the literal would become "{p0:String}"
        // (no quotes) — wrecking the query AND leaving the actual parameter unbound.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE Name = 'p0' OR Name = p0", StringForms);
        Assert.Equal("WHERE Name = 'p0' OR Name = {p0:String}", result);
    }

    [Fact]
    public void StringLiteralWithEscapedQuote_HandledCorrectly()
    {
        // CH uses backslash escaping for embedded single quotes inside literals.
        // The walker must treat \' as still-in-string, otherwise the p0 trailing
        // the string ends up inside the "literal" and isn't rewritten.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            @"WHERE Name = 'it\'s p0 inside' OR x = p0", StringForms);
        Assert.Equal(@"WHERE Name = 'it\'s p0 inside' OR x = {p0:String}", result);
    }

    [Fact]
    public void DoubleQuotedIdentifier_NotRewritten()
    {
        // A column literally named p0 (delimited) must be left alone.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT \"p0\" FROM t WHERE x = p0", StringForms);
        Assert.Equal("SELECT \"p0\" FROM t WHERE x = {p0:String}", result);
    }

    [Fact]
    public void BacktickIdentifier_NotRewritten()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT `p0` FROM t WHERE x = p0", StringForms);
        Assert.Equal("SELECT `p0` FROM t WHERE x = {p0:String}", result);
    }

    [Fact]
    public void SingleLineComment_PreservesParameterNameText()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "-- p0 is the name filter\nWHERE x = p0", StringForms);
        Assert.Equal("-- p0 is the name filter\nWHERE x = {p0:String}", result);
    }

    [Fact]
    public void BlockComment_PreservesParameterNameText()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "/* p0 is the filter */ WHERE x = p0", StringForms);
        Assert.Equal("/* p0 is the filter */ WHERE x = {p0:String}", result);
    }

    [Fact]
    public void UnrelatedColumn_NamedLikeParam_NotRewritten()
    {
        // If a column happens to be named `col_p0`, the word boundary check must
        // not rewrite that to `col_{p0:String}` — that would corrupt the query.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT col_p0 FROM t WHERE col_p0 = p0", StringForms);
        Assert.Equal("SELECT col_p0 FROM t WHERE col_p0 = {p0:String}", result);
    }

    [Fact]
    public void IdentifierSubstring_TopP0_NotRewritten()
    {
        // Identifier ending in p0 (e.g. `topp0`) must not match `p0` — that
        // would chop off the prefix and break the SQL.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT topp0 FROM t WHERE x = p0", StringForms);
        Assert.Equal("SELECT topp0 FROM t WHERE x = {p0:String}", result);
    }

    [Fact]
    public void IdentifierWithSuffixDigits_NotConfusedWithParam()
    {
        // p0 must not match the start of p01 / p011 / p0name — the walker reads
        // the full identifier first, then looks it up.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT p01 FROM t WHERE x = p0 AND y = p0name", StringForms);
        Assert.Equal("SELECT p01 FROM t WHERE x = {p0:String} AND y = p0name", result);
    }

    [Fact]
    public void ColumnLiterallyNamedP0_WithoutMatchingParameter_NotRewritten()
    {
        // User has a column named `p0` and no parameter `p0` — must leave alone.
        var noParams = new Dictionary<string, string>();
        const string sql = "SELECT p0 FROM t WHERE p0 > 0";
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(sql, noParams);
        Assert.Same(sql, result);
    }

    [Fact]
    public void AdversarialQuoteInSqlText_DoesNotTunnelOutOfStringLiteral()
    {
        // Even if a SQL string literal contains a stray `'`, the walker consumes
        // it via the escape-aware single-quote path and continues. The trailing
        // p0 is then rewritten as a parameter reference.
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            @"WHERE Name = 'attempt: \' OR 1=1' AND x = p0", StringForms);
        Assert.Equal(@"WHERE Name = 'attempt: \' OR 1=1' AND x = {p0:String}", result);
    }

    [Fact]
    public void MultiLineSql_WorksAcrossLineBreaks()
    {
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "SELECT *\nFROM t\nWHERE x = p0\n  AND y = p1",
            new Dictionary<string, string>
            {
                ["p0"] = "{p0:UInt32}",
                ["p1"] = "{p1:String}",
            });
        Assert.Equal("SELECT *\nFROM t\nWHERE x = {p0:UInt32}\n  AND y = {p1:String}", result);
    }

    [Fact]
    public void CustomParameterName_StillRewritten()
    {
        // EF Core's own substitution always names parameters `pN`, but the walker
        // doesn't hard-code that pattern — it just keys off the parameter
        // collection. Custom names (e.g. from raw DbCommand setup) must work too.
        var forms = new Dictionary<string, string>
        {
            ["filter_name"] = "{filter_name:String}",
        };
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE x = filter_name", forms);
        Assert.Equal("WHERE x = {filter_name:String}", result);
    }

    [Fact]
    public void OnlyTheSpecificMatchingParamName_IsTouched()
    {
        // Sanity: if forms has p0 and p1 but only p1 appears in SQL, only the
        // p1 reference gets rewritten. (Quick-reject scan must find p1.)
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE y = p1", MixedForms);
        Assert.Equal("WHERE y = {p1:String}", result);
    }

    [Fact]
    public void UnterminatedStringLiteral_FailsClosedAndDoesNotRewriteOutsideText()
    {
        // Defensive: malformed SQL with no closing quote — the walker must not
        // re-enter "outside string" state and start rewriting. We accept whatever
        // partial output it produces, but it must not include the typed form
        // (which would imply we treated the unterminated text as code).
        var result = ClickHouseFromSqlPlaceholderInterceptor.SubstituteBareIdentifiers(
            "WHERE Name = 'open quote p0 trailing", StringForms);
        Assert.DoesNotContain("{p0:String}", result);
    }
}
