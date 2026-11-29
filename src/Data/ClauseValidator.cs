// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Collections.Frozen;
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
/// Besides whatever does not parse as the clause it stands for, five things are refused: comments,
/// which no condition needs and which are the means to hide the rest of a command; OPENROWSET,
/// OPENDATASOURCE and OPENQUERY, which reach past the connection query_table was given, to run a
/// query text on a server (this one included) or to read a file on it; names in four parts, which
/// reach another server through a linked server and read there as whatever login it maps to; the
/// system functions in <see cref="RefusedFunctions"/>, which reach out through a path or a query
/// text they are handed; and NEXT VALUE FOR, which advances a sequence. Calls to other functions are
/// accepted: SQL Server does not let a user-defined function modify the database, and reading
/// through the database's own functions is part of reading it.
/// </para>
/// <para>
/// The refused functions are matched here by name as written, case aside. SQL Server reads a name
/// more loosely than that, under the collation of the database (see
/// <see cref="ReadAsRefusedFunction"/>), so a clause that passes here also goes through a check only
/// SQL Server can make, on the connection, before the command is sent: <see cref="ClauseNames"/>
/// carries what that check needs.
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

    /// <summary>
    /// System functions refused by name, each with what it does. All but one read a file, or a URL,
    /// at a path they are handed: a path such as <c>\\host\share\x</c> makes SQL Server open it on
    /// that machine and sign in there as its service account, which hands the machine credentials to
    /// crack or relay. On SQL Server 2025, sys.dm_os_file_exists did so for a login with no server
    /// permission at all (sys.dm_os_enumerate_filesystem answered that login too, with no rows), and
    /// sys.fn_xe_file_target_read_file for one with the VIEW SERVER STATE the README recommends; the
    /// others asked for more (VIEW SERVER SECURITY AUDIT, ALTER TRACE, db_owner). The remaining one
    /// compiles a query text handed to it in a string, where the checks on tokens cannot see.
    /// </summary>
    /// <remarks>
    /// Matched on every identifier in the clause, whatever its schema or database: each way of calling
    /// one of these (<c>sys.x(...)</c>, <c>master.sys.x(...)</c>, <c>x(...)</c>, the legacy
    /// <c>::x(...)</c>, in FROM, in APPLY or as a scalar call) builds a different node, but every one
    /// carries the name in an <see cref="Identifier"/>. Here the match is on the name as written, case
    /// aside; <see cref="ReadAsRefusedFunction"/> says how the other spellings are caught.
    /// </remarks>
    private static readonly FrozenDictionary<string, string> RefusedFunctions = new Dictionary<string, string>
    {
        ["dm_exec_describe_first_result_set"] = QueryText,
        ["dm_os_enumerate_filesystem"] = PathReader,
        ["dm_os_file_exists"] = PathReader,
        ["fn_dump_dblog"] = PathReader,
        ["fn_dump_dblog_xtp"] = PathReader,
        ["fn_filelog"] = PathReader,
        ["fn_full_dblog"] = PathReader,
        ["fn_get_audit_file"] = PathReader,
        ["fn_get_audit_file_v2"] = PathReader,
        ["fn_ledger_retrieve_digests_from_url"] = PathReader,
        ["fn_trace_gettable"] = PathReader,
        ["fn_xe_file_target_read_file"] = PathReader,
    }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    private const string PathReader = "reads a file or a URL at a path it is handed, and a path can point to another machine";
    private const string QueryText = "compiles a query text handed to it in a string, where nothing checks it";

    /// <summary>The names of the refused system functions, all in the sys schema, as SQL Server spells them.</summary>
    public static IEnumerable<string> RefusedFunctionNames => RefusedFunctions.Keys;

    /// <summary>
    /// Refuses a <c>where</c> that is not exactly one boolean expression that only reads, and returns
    /// the names it holds.
    /// </summary>
    /// <exception cref="ToolInputException">The text is anything else, or too long.</exception>
    public static ClauseNames RequireBooleanExpression(string where)
    {
        RequireLength(where, "where", WhereExample);
        return OnLargeStack(() => CheckBooleanExpression(where));
    }

    /// <summary>
    /// Refuses an <c>order_by</c> that is not exactly one ORDER BY list that only reads, and returns
    /// the names it holds.
    /// </summary>
    /// <exception cref="ToolInputException">The text is anything else, or too long.</exception>
    public static ClauseNames RequireOrderByList(string orderBy)
    {
        RequireLength(orderBy, "order_by", OrderByExample);
        return OnLargeStack(() => CheckOrderByList(orderBy));
    }

    /// <summary>
    /// The refusal for a name that SQL Server reads as one of <see cref="RefusedFunctions"/>, found by
    /// asking SQL Server how it reads the names a clause holds.
    /// </summary>
    /// <remarks>
    /// <para>
    /// SQL Server matches a name under the collation of the database it looks in, which ignores more
    /// than letter case. On SQL Server 2025, in a database with SQL_Latin1_General_CP1_CI_AS,
    /// sys.[dm_os_file_exists] was still found with spaces, an emoji, a tag character or a code point
    /// Unicode has not assigned after it; with a zero-width joiner or U+FEFF inside it; in full-width
    /// letters; and with the ligature U+FB01 for "fi". Where the collation ignores accents, an accented
    /// letter stands for the plain one too. Across the accent-insensitive collations, over a thousand
    /// characters compare equal to an ASCII letter or digit, many of them with no Unicode decomposition
    /// that would say so (letters with a stroke, small capitals, the digits of other scripts, dice
    /// faces), and some collations hold even ASCII letters equal (v and w in Finnish_Swedish_100).
    /// </para>
    /// <para>
    /// No table kept here could follow that across every collation and version, so the server is
    /// asked: each name in the clause is compared with the refused names in sys.all_objects, whose
    /// names compare under the collation of their database. A name of an object in the sys schema
    /// resolved only when it compared equal under the database's collation, in every case measured, so
    /// that comparison finds whatever SQL Server would call; it also finds a few names SQL Server would
    /// not (in Finnish_Swedish_100, fn_get_audit_file_w2 compares equal to fn_get_audit_file_v2, yet
    /// does not resolve), which costs nothing but a refusal no real clause meets.
    /// </para>
    /// </remarks>
    public static ToolInputException ReadAsRefusedFunction(string parameter, string name, string function) =>
        new($"'{parameter}' names {Visible(name)}, which SQL Server reads as sys.{function}, a function that "
            + $"{RefusedFunctions[function]}.",
            "SQL Server compares names under the database's collation, which can ignore characters such as "
            + "spaces at the end, invisible characters and emoji, and read others as plain letters, such as "
            + "full-width ones. query_table asks SQL Server how it reads every name in 'where' and 'order_by' "
            + "before running the command, and does not accept, under any spelling, the system functions that "
            + "open a path or compile a query text of their own. To see an object's columns, use "
            + "get_table_schema.",
            new Dictionary<string, string> { [parameter] = parameter == "order_by" ? OrderByExample : WhereExample });

    /// <summary>A name with every character outside printable ASCII written as its code point, so that none is invisible.</summary>
    private static string Visible(string name) =>
        string.Concat(name.EnumerateRunes().Select(r => r.Value is > 0x20 and < 0x7F
            ? r.ToString()
            : string.Create(CultureInfo.InvariantCulture, $"<U+{r.Value:X4}>")));

    /// <summary>
    /// Refuses to send a command that is not exactly one SELECT. The last check before query_table
    /// runs it, made on the very text that would be sent.
    /// </summary>
    /// <exception cref="ToolInputException">The command is anything else.</exception>
    public static void RequireSingleSelect(string sql) => OnLargeStack(() => CheckSingleSelect(sql));

    private static ClauseNames CheckBooleanExpression(string where)
    {
        var parser = NewParser();
        RefuseTokens(parser.GetTokenStream(new StringReader(where), out _), "where", WhereExample);

        var expression = parser.ParseBooleanExpression(new StringReader(where), out var errors);
        if (expression is null || errors.Count > 0)
            throw new ToolInputException(
                $"'where' is not a single boolean expression; the T-SQL parser stopped {Stop(errors, 0)}",
                WhereHint,
                new { where = WhereExample });

        return RefuseReach(expression, "where", WhereExample);
    }

    private static ClauseNames CheckOrderByList(string orderBy)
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

        return RefuseReach(clause, "order_by", OrderByExample);
    }

    private static void CheckSingleSelect(string sql)
    {
        var script = NewParser().Parse(new StringReader(sql), out var errors) as TSqlScript;

        var isOneSelect = script is not null
                          && errors.Count == 0
                          && Statements(script) is [SelectStatement { Into: null, WithCtesAndXmlNamespaces: null, QueryExpression: QuerySpecification } select]
                          && RefusedToken(script.ScriptTokenStream) is null
                          && FindReach(select) is null;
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

    private static void OnLargeStack(Action check) => OnLargeStack(() =>
    {
        check();
        return true;
    });

    /// <summary>
    /// Runs <paramref name="check"/> on a thread with <see cref="StackBytes"/> of stack, returns what it
    /// returns, and rethrows whatever it throws on the calling thread.
    /// </summary>
    private static T OnLargeStack<T>(Func<T> check)
    {
        ExceptionDispatchInfo? failure = null;
        T result = default!;
        var thread = new Thread(() =>
        {
            try
            {
                result = check();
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
        return result;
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

    /// <summary>
    /// Refuses a clause that writes or reaches past the connection, and returns the names it holds
    /// when it does neither.
    /// </summary>
    private static ClauseNames RefuseReach(TSqlFragment clause, string parameter, string example)
    {
        var finder = new ReachFinder();
        clause.Accept(finder);

        switch (finder.Found)
        {
            case null:
                return new ClauseNames(finder.Names, finder.Databases);
            case SchemaObjectName remote:
                throw new ToolInputException(
                    $"'{parameter}' names {Bracketed(remote)}, which SQL Server would read on another server, "
                    + $"[{remote.ServerIdentifier.Value}], through a linked server.",
                    "query_table reads only through the connection it was given, so a name in four parts "
                    + "(server.database.schema.object) is not accepted, not even one that names this server: "
                    + "SQL Server reads it through the linked server, as whatever login that server maps to. "
                    + "Name the object in one to three parts, which reads it on the connected server.",
                    new Dictionary<string, string> { [parameter] = example });
            case NextValueForExpression:
                throw new ToolInputException(
                    $"'{parameter}' uses NEXT VALUE FOR, which advances a sequence.",
                    "query_table only reads. The last value a sequence handed out is current_value in "
                    + "sys.sequences, which query_table can read.",
                    new { table = "sequences", schema = "sys", columns = "name, current_value" });
            case Identifier function:
                throw new ToolInputException(
                    $"'{parameter}' calls sys.{function.Value.ToLowerInvariant()}, which {RefusedFunctions[function.Value]}.",
                    "query_table reads tables and views, and does not accept the system functions that open "
                    + "a path or compile a query text of their own: on a path such as \\\\host\\share, SQL "
                    + "Server signs in to that host as its service account. To see an object's columns, use "
                    + "get_table_schema.",
                    new Dictionary<string, string> { [parameter] = example });
        }

        throw new InvalidOperationException($"Unexpected {finder.Found.GetType().Name} found in '{parameter}'.");
    }

    /// <summary>A multi-part name with every part in brackets, as T-SQL would quote it.</summary>
    private static string Bracketed(SchemaObjectName name) =>
        string.Join('.', name.Identifiers.Select(part => $"[{part?.Value?.Replace("]", "]]")}]"));

    /// <summary>
    /// The first part of <paramref name="fragment"/> that would change something or reach past the
    /// connection, or null when there is none.
    /// </summary>
    private static TSqlFragment? FindReach(TSqlFragment fragment)
    {
        var finder = new ReachFinder();
        fragment.Accept(finder);
        return finder.Found;
    }

    /// <summary>
    /// Finds, inside an expression, what writes or reaches past the connection, and collects the names
    /// it holds. Statements that write cannot appear in one, and SELECT ... INTO cannot either; NEXT
    /// VALUE FOR is what is left of writing. Reaching out is a name with a server part, or a call to one
    /// of <see cref="RefusedFunctions"/>.
    /// </summary>
    private sealed class ReachFinder : TSqlFragmentVisitor
    {
        public TSqlFragment? Found { get; private set; }

        /// <summary>Every identifier, as written once its quotes are removed.</summary>
        public HashSet<string> Names { get; } = new(StringComparer.Ordinal);

        /// <summary>Every database a multi-part name points to.</summary>
        public HashSet<string> Databases { get; } = new(StringComparer.Ordinal);

        public override void Visit(NextValueForExpression node) => Found ??= node;

        public override void Visit(SchemaObjectName node)
        {
            if (node.ServerIdentifier is not null) Found ??= node;
            else if (node.DatabaseIdentifier?.Value is { Length: > 0 } database) Databases.Add(database);
        }

        public override void Visit(Identifier node)
        {
            if (node.Value is not { } name) return;
            Names.Add(name);
            if (RefusedFunctions.ContainsKey(name)) Found ??= node;
        }
    }
}

/// <summary>
/// The names a clause holds, for the check only SQL Server can make: whether it reads any of them as
/// one of the system functions query_table refuses (see <see cref="ClauseValidator.ReadAsRefusedFunction"/>).
/// </summary>
/// <param name="Names">Every identifier in the clause, as written once its quotes are removed.</param>
/// <param name="Databases">Every database a name in three parts points to, where SQL Server reads that name under that database's collation.</param>
internal sealed record ClauseNames(IReadOnlySet<string> Names, IReadOnlySet<string> Databases)
{
    /// <summary>What a clause that was not given holds.</summary>
    public static ClauseNames None { get; } = new(new HashSet<string>(), new HashSet<string>());
}
