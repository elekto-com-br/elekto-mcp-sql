// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using System.Runtime.ExceptionServices;
using Microsoft.SqlServer.TransactSql.ScriptDom;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// Reads the free-text <c>where</c> and <c>order_by</c> of query_table with Microsoft's T-SQL parser
/// before anything reaches SQL Server, so that each can only be what it stands for: one boolean
/// expression and one ORDER BY list, which may read whatever the login can read and change nothing.
/// </summary>
/// <remarks>
/// <para>
/// Both clauses are spliced into the SELECT that query_table assembles. Up to 2.3.5 they went in as
/// written, so a <c>where</c> of <c>1=1) DELETE FROM [dbo].[T] --</c> closed the parenthesis around
/// it, began a second statement and commented out the rest, and SQL Server ran both; an
/// <c>order_by</c> did the same with no parenthesis to close. Only the login's permissions stood in
/// the way.
/// </para>
/// <para>
/// A parser rather than a pattern: a list of keywords would refuse a column named Updated and miss a
/// statement spelled in a way the list did not foresee, while the parser reads the text the way SQL
/// Server will, so a ';' inside a string stays in the string and a subquery stays an expression.
/// </para>
/// <para>
/// Besides whatever does not parse as the clause it stands for, three things are refused: comments,
/// which no condition needs and which are the means to hide the rest of a command; OPENROWSET,
/// OPENDATASOURCE and OPENQUERY, which reach past the connection query_table was given, to run a
/// query text on a server (this one included) or to read a file on it; and NEXT VALUE FOR, which
/// advances a sequence. Calls to functions are accepted: SQL Server does not let a user-defined
/// function modify the database, and reading through the database's own functions is part of
/// reading it.
/// </para>
/// <para>
/// The whole command is parsed once more before it is sent, and must be exactly one SELECT. When
/// both clauses pass, so does the command; the second check is there so that a mistake in how the
/// command is assembled refuses to run rather than runs.
/// </para>
/// <para>
/// The parser descends recursively, a level or more for every nested parenthesis, CASE or subquery,
/// and on a thread of the usual size it overflows the stack within a thousand levels. A stack
/// overflow cannot be caught: it would end the server. So every parse runs on a thread of its own
/// with <see cref="StackBytes"/> of stack, and a clause may hold at most
/// <see cref="MaxClauseLength"/> characters, which bounds how deep it can nest. At that length, the
/// deepest nesting measured (<c>-(-(-(...)))</c>) needed between 16 and 32 MB, and the slowest
/// (nested parentheses) took about a second.
/// </para>
/// </remarks>
internal static class ClauseValidator
{
    /// <summary>The longest <c>where</c> or <c>order_by</c> accepted, in characters.</summary>
    public const int MaxClauseLength = 16_384;

    /// <summary>The stack each parse runs on; reserved address space, committed only as it is used.</summary>
    private const int StackBytes = 64 * 1024 * 1024;

    private const string WhereExample = "Source = 'BDS' AND ReferenceDate >= '2026-01-01'";
    private const string OrderByExample = "ReferenceDate DESC, Name";

    private const string WhereHint =
        "'where' is the condition of a WHERE clause, without the keyword WHERE: one expression that is "
        + "true or false, such as comparisons joined by AND and OR. It may call functions and hold "
        + "subqueries, and nothing may follow it. A name that is a T-SQL keyword goes in brackets, as in "
        + "[Order] = 1.";

    private const string OrderByHint =
        "'order_by' is the list of an ORDER BY clause, without the keywords ORDER BY: columns or "
        + "expressions separated by commas, each optionally followed by ASC or DESC, and nothing after "
        + "them. A name that is a T-SQL keyword goes in brackets, as in [Order] DESC.";

    /// <summary>The statement an <c>order_by</c> is parsed inside of. It is never sent anywhere.</summary>
    private const string OrderByScaffold = "SELECT 1 ORDER BY ";

    /// <summary>Refuses a <c>where</c> that is not exactly one boolean expression that only reads.</summary>
    /// <exception cref="ToolInputException">The text is anything else, or too long.</exception>
    public static void RequireBooleanExpression(string where)
    {
        RequireLength(where, "where", WhereExample);
        OnLargeStack(() => CheckBooleanExpression(where));
    }

    /// <summary>Refuses an <c>order_by</c> that is not exactly one ORDER BY list that only reads.</summary>
    /// <exception cref="ToolInputException">The text is anything else, or too long.</exception>
    public static void RequireOrderByList(string orderBy)
    {
        RequireLength(orderBy, "order_by", OrderByExample);
        OnLargeStack(() => CheckOrderByList(orderBy));
    }

    /// <summary>
    /// Refuses to send a command that is not exactly one SELECT. The last check before query_table
    /// runs it, made on the very text that would be sent.
    /// </summary>
    /// <exception cref="ToolInputException">The command is anything else.</exception>
    public static void RequireSingleSelect(string sql) => OnLargeStack(() => CheckSingleSelect(sql));

    private static void CheckBooleanExpression(string where)
    {
        var parser = NewParser();
        RefuseTokens(parser.GetTokenStream(new StringReader(where), out _), "where", WhereExample);

        var expression = parser.ParseBooleanExpression(new StringReader(where), out var errors);
        if (expression is null || errors.Count > 0)
            throw new ToolInputException(
                $"'where' is not a single boolean expression; the T-SQL parser stopped {Stop(errors, 0)}",
                WhereHint,
                new { where = WhereExample });

        RefuseWrites(expression, "where");
    }

    private static void CheckOrderByList(string orderBy)
    {
        var parser = NewParser();
        RefuseTokens(parser.GetTokenStream(new StringReader(orderBy), out _), "order_by", OrderByExample);

        var text = OrderByScaffold + orderBy;
        var script = parser.Parse(new StringReader(text), out var errors) as TSqlScript;
        if (script is null || errors.Count > 0)
            throw new ToolInputException(
                $"'order_by' is not an ORDER BY list; the T-SQL parser stopped {Stop(errors, OrderByScaffold.Length)}",
                OrderByHint,
                new { order_by = OrderByExample });

        if (Statements(script) is not [SelectStatement { QueryExpression: QuerySpecification { OrderByClause: { } clause } } select])
            throw new ToolInputException(
                "'order_by' holds a second statement after the ORDER BY list.",
                OrderByHint,
                new { order_by = OrderByExample });

        // OPTION (...), FOR XML and OFFSET parse as part of the same SELECT, so the list must be where
        // the statement ends.
        var listEnd = clause.StartOffset + clause.FragmentLength;
        var statementEnd = select.StartOffset + select.FragmentLength;
        if (listEnd != statementEnd)
            throw new ToolInputException(
                $"'order_by' goes on past the ORDER BY list, with '{text[listEnd..statementEnd].Trim()}'.",
                "Pass the list alone: query_table pages through 'top' and 'skip' itself, and takes no "
                + "OPTION or FOR clause.",
                new { order_by = OrderByExample });

        RefuseWrites(clause, "order_by");
    }

    private static void CheckSingleSelect(string sql)
    {
        var script = NewParser().Parse(new StringReader(sql), out var errors) as TSqlScript;

        var isOneSelect = script is not null
                          && errors.Count == 0
                          && Statements(script) is [SelectStatement { Into: null, WithCtesAndXmlNamespaces: null, QueryExpression: QuerySpecification } select]
                          && RefusedToken(script.ScriptTokenStream) is null
                          && FindWrite(select) is null;
        if (!isOneSelect)
            throw new ToolInputException(
                "The command assembled from these parameters is not a single SELECT, so it was not sent"
                + (errors.Count > 0 ? $"; the T-SQL parser stopped {Stop(errors, 0)}" : "."),
                "Simplify 'where' and 'order_by'. The parameters are checked one by one before the command "
                + "is assembled, so a call that gets this far points to a fault in query_table itself.",
                null);
    }

    private static void RequireLength(string clause, string parameter, string example)
    {
        if (clause.Length <= MaxClauseLength) return;

        throw new ToolInputException(
            string.Create(CultureInfo.InvariantCulture,
                $"'{parameter}' is {clause.Length:N0} characters long, and query_table accepts up to {MaxClauseLength:N0}."),
            "Shorten it. A long list of literal values usually reads better as a subquery on the table "
            + "that holds them.",
            new Dictionary<string, string> { [parameter] = example });
    }

    /// <summary>
    /// Runs <paramref name="check"/> on a thread with <see cref="StackBytes"/> of stack, and rethrows
    /// whatever it throws on the calling thread.
    /// </summary>
    private static void OnLargeStack(Action check)
    {
        ExceptionDispatchInfo? failure = null;
        var thread = new Thread(() =>
        {
            try
            {
                check();
            }
            catch (Exception ex)
            {
                failure = ExceptionDispatchInfo.Capture(ex);
            }
        }, StackBytes)
        {
            IsBackground = true,
            Name = "query_table clause check"
        };
        thread.Start();
        thread.Join();
        failure?.Throw();
    }

    /// <summary>
    /// The parser of SQL Server 2025, the newest release, which reads the syntax of every earlier
    /// version; a construct the connected server does not know still fails there, as a syntax error.
    /// Quoted identifiers are on, as SqlClient sets them for every connection.
    /// </summary>
    private static TSql170Parser NewParser() => new(initialQuotedIdentifiers: true);

    private static List<TSqlStatement> Statements(TSqlScript script) =>
        script.Batches.SelectMany(b => b.Statements).ToList();

    /// <summary>Where and why the parser stopped, as the end of a sentence.</summary>
    /// <param name="scaffoldLength">How much text was parsed ahead of the caller's, so positions count from the caller's first character.</param>
    private static string Stop(IList<ParseError> errors, int scaffoldLength)
    {
        if (errors.Count == 0) return "without saying where.";
        var first = errors[0];
        return $"at character {Math.Max(first.Offset - scaffoldLength, 0) + 1}: {first.Message}";
    }

    private static void RefuseTokens(IList<TSqlParserToken> tokens, string parameter, string example)
    {
        if (RefusedToken(tokens) is not { } refused) return;

        var (error, hint) = refused.TokenType switch
        {
            TSqlTokenType.SingleLineComment or TSqlTokenType.MultilineComment => (
                $"'{parameter}' holds a comment, and comments are not accepted in it.",
                "Remove the comment ('--' to the end of the line, or '/* */'). Text inside quotes is not a "
                + "comment and needs no change."),
            TSqlTokenType.Semicolon or TSqlTokenType.ProcNameSemicolon => (
                $"'{parameter}' holds a ';', which ends a statement.",
                $"Remove the ';': '{parameter}' is one clause, and nothing may follow it. A ';' inside a quoted "
                + "string is fine."),
            _ => (
                $"'{parameter}' calls {refused.Text.ToUpperInvariant()}, which reaches past query_table's own "
                + "connection, to run a query text on a server or to read a file on it.",
                "query_table reads only through the connection it was given, so OPENROWSET, OPENDATASOURCE "
                + "and OPENQUERY are not accepted. Read the table or view directly, or through a subquery.")
        };
        throw new ToolInputException(error, hint, new Dictionary<string, string> { [parameter] = example });
    }

    /// <summary>The first token neither clause may hold, or null when there is none.</summary>
    /// <remarks>
    /// Judged on tokens rather than on text: OPENROWSET, OPENDATASOURCE and OPENQUERY are reserved
    /// words, so they arrive as keywords in any letter case, while <c>[OpenQuery]</c> is a column name
    /// and <c>'--'</c> is a string.
    /// </remarks>
    private static TSqlParserToken? RefusedToken(IList<TSqlParserToken> tokens) =>
        tokens.FirstOrDefault(t => t.TokenType is TSqlTokenType.SingleLineComment or TSqlTokenType.MultilineComment
            or TSqlTokenType.Semicolon or TSqlTokenType.ProcNameSemicolon
            or TSqlTokenType.OpenRowSet or TSqlTokenType.OpenDataSource or TSqlTokenType.OpenQuery);

    private static void RefuseWrites(TSqlFragment clause, string parameter)
    {
        if (FindWrite(clause) is null) return;

        throw new ToolInputException(
            $"'{parameter}' uses NEXT VALUE FOR, which advances a sequence.",
            "query_table only reads. The last value a sequence handed out is current_value in "
            + "sys.sequences, which query_table can read.",
            new { table = "sequences", schema = "sys", columns = "name, current_value" });
    }

    /// <summary>The first part of <paramref name="fragment"/> that would change something, or null.</summary>
    private static TSqlFragment? FindWrite(TSqlFragment fragment)
    {
        var finder = new WriteFinder();
        fragment.Accept(finder);
        return finder.Found;
    }

    /// <summary>
    /// Finds what writes from inside an expression. Statements that write cannot appear in one, and
    /// SELECT ... INTO cannot either; NEXT VALUE FOR is what is left.
    /// </summary>
    private sealed class WriteFinder : TSqlFragmentVisitor
    {
        public TSqlFragment? Found { get; private set; }

        public override void Visit(NextValueForExpression node) => Found ??= node;
    }
}
