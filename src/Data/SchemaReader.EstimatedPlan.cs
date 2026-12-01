// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// The plan SQL Server would compile now for a stored procedure, given values for its parameters, or for
/// one SELECT, summarized as the Query Store plans are.
/// </summary>
/// <remarks>
/// <para>
/// Under SET SHOWPLAN_XML ON, SQL Server compiles what it is sent and returns the plan instead of running
/// it: on SQL Server 2019 and 2025 a DELETE and a CREATE TABLE sent that way changed nothing, and the plan
/// was neither cached nor recorded by the Query Store. The SET must be a batch of its own (error 1067
/// otherwise), so turning it on, compiling and turning it off are separate round trips on one connection.
/// The only code compiling runs is that of a deterministic CLR function or method with constant arguments, which
/// SQL Server folds into a constant while it optimizes.
/// </para>
/// <para>
/// Those round trips are made inside a transaction, which changes nothing and is rolled back. It is there
/// because SqlClient's connection resiliency (ConnectRetryCount, 1 by default) replaces a session that dropped
/// with a recovered one, and the recovered session does not have SHOWPLAN on: measured on SQL Server 2025, a
/// session killed after SET SHOWPLAN_XML ON came back running SELECT 1 rather than compiling it. SQL Server
/// will not recover a session with an open transaction, so a drop between the check below and the call makes
/// the call fail instead of running it. The statistics compiling creates or updates are kept: SQL Server makes
/// them in transactions of their own.
/// </para>
/// <para>
/// A procedure that already ran may have a plan in the plan cache. Asked for it under SHOWPLAN, SQL Server
/// returns that plan (RetrievedFromCache) instead of compiling one, so it was compiled for the values of the
/// run that cached it. It is the plan a run would reuse now, and the answer says so.
/// </para>
/// <para>
/// A procedure is compiled through an RPC with typed parameters, which returns the plan of every statement
/// compiled for those values (each plan's ParameterCompiledValue). Nothing else does that: an ad hoc query
/// sent with parameters (sp_executesql) returns no plan under SHOWPLAN, EXEC of a string returns only the
/// call, and a variable is estimated as an unknown value. So the values of 'parameters' are never sent as
/// SQL: each is converted to the parameter's declared type first, by SQL Server, and passed as a typed
/// parameter. Compiling a procedure that way needs EXECUTE on it, besides SHOWPLAN; one that reads tables
/// the login cannot read still compiles, through ownership chaining, as it would run.
/// </para>
/// <para>
/// Compiling is not free of effects. It creates the statistics a column lacks and updates stale ones before
/// using them, as running would, and does so for a login that can only read; with
/// AUTO_UPDATE_STATISTICS_ASYNC on, a stale statistic is used as it is and its update queued. Every answer
/// says which applies, and names the statistics whose last update came after the compilation began.
/// </para>
/// <para>
/// Everything that reads (the permission checks, the conversion of the values, the check of the names in a
/// query) runs before SHOWPLAN is turned on, since under it a SELECT returns its plan rather than its rows,
/// and a check would pass without having looked. A SELECT 1 sent after the SET must come back as its own
/// plan before anything is compiled. SHOWPLAN is then turned off, and a SELECT 1 must come back as 1,
/// before the connection is closed; a connection that cannot be shown to be clean is cleared from the pool
/// instead of going back to it. (A pooled connection that went back with SHOWPLAN on came out with it off
/// on SQL Server 2019 and 2025, since SqlClient resets a connection it reuses; nothing here relies on that.)
/// </para>
/// <para>
/// What SHOWPLAN cannot compile, measured on SQL Server 2019 and 2025: a procedure that creates a
/// temporary table with SELECT ... INTO, or adds a column to one with ALTER TABLE, and then uses it fails as
/// a whole (errors 208 and 207), because the table or the column exists only once those statements have
/// run. One that creates its temporary table with CREATE TABLE compiles, and the statements that read it
/// are estimated for an empty table, as are those that read a table variable. A procedure it calls is
/// compiled without the values it would be passed, and dynamic SQL is compiled only when it runs, so its
/// statements are not in the plan.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    /// <summary>How much of a value passed to a parameter, or of a query, an answer repeats.</summary>
    private const int EchoLength = 500;

    /// <summary>The parameter error 201 names, as in: expects parameter '@d', which was not supplied.</summary>
    private static readonly Regex QuotedParameter = new(@"'(@[^']+)'", RegexOptions.Compiled);

    /// <summary>The temporary table error 208 names, as in: Invalid object name '#np'.</summary>
    private static readonly Regex QuotedTemporaryTable = new(@"'(#[^']+)'", RegexOptions.Compiled);

    private const string TemporaryTablesNote =
        "A statement with temporary_tables reads a temporary table or a table variable that nothing filled, since "
        + "nothing ran, so SQL Server compiled it as if the table were empty. When the code runs, SQL Server compiles "
        + "such a statement as it reaches it, with the rows the table then holds (for a table variable, from "
        + "compatibility level 150 on), so its plan can differ.";

    private const string CalledProcedureNote =
        "A statement with called_procedure belongs to a procedure the one compiled calls. SQL Server compiled it "
        + "without the values it would be passed, so its estimates do not follow them; compile that procedure with "
        + "its own values for those.";

    private const string PlanFromCacheNote =
        "plan_from_cache: SQL Server compiled nothing and returned the plan already in its plan cache. That plan was "
        + "compiled for the values of the run that cached it, which each statement's compiled_value shows, not for "
        + "those given here; it is the plan a run reuses now, whatever its values, until SQL Server recompiles it "
        + "(after sp_recompile, a statistics update or a restart, for instance).";

    private const string StatisticsChangedNote =
        "statistics_changed_by_compile names the statistics the plans used whose last update came after this "
        + "compilation began: it created or updated them, unless something else did at the same moment.";

    private const string QueryInsteadHint =
        "Compile the statements that matter one at a time in 'query', with their parameters written as literal "
        + "values: for a SELECT ... INTO leave INTO out, and where a statement reads the temporary table, replace "
        + "it with the query that fills it, as a derived table or a CTE.";

    /// <summary>Whether SQL Server lets this login compile plans in the database, and what refuses it.</summary>
    /// <param name="Granted">The login holds SHOWPLAN in the database, granted or implied.</param>
    /// <param name="AlterTrace">The login holds ALTER TRACE on the server, which implies SHOWPLAN in every database.</param>
    /// <param name="DeniedTo">The principals in the login's token, itself and its roles, to which SHOWPLAN is denied here.</param>
    /// <param name="User">The login's user in the database.</param>
    internal sealed record ShowplanAccess(bool Granted, bool AlterTrace, IReadOnlyList<string> DeniedTo, string User)
    {
        /// <summary>
        /// Refused by a DENY: one the login can see in sys.database_permissions, or one there must be, since
        /// ALTER TRACE would otherwise give SHOWPLAN.
        /// </summary>
        public bool Denied => !Granted && (DeniedTo.Count > 0 || AlterTrace);
    }

    /// <summary>The database settings that decide what compiling does to statistics, and when it began.</summary>
    private sealed record CompileSettings(bool AutoCreate, bool AutoUpdate, bool AutoUpdateAsync, DateTime Started);

    /// <summary>The procedure a call names, as the catalog holds it.</summary>
    /// <param name="Type">sys.objects.type: P for T-SQL; PC (CLR), X (extended) and RF (replication filter) are listed too.</param>
    private sealed record EstimatedProcedure(int ObjectId, string Schema, string Name, bool CanExecute, string Type)
    {
        public string Quoted => $"{QuoteName(Schema)}.{QuoteName(Name)}";
    }

    /// <summary>A parameter as the procedure declares it, in sys.parameters.</summary>
    private sealed record DeclaredParameter(
        string Name, string BaseType, string? TypeName, string? TypeSchema, short MaxLength, byte Precision, byte Scale,
        bool IsOutput, bool IsTable, bool IsCursor, bool IsAssembly, bool IsAlias)
    {
        public string Declaration => SqlTypeFormatter.Format(BaseType, MaxLength, Precision, Scale);

        /// <summary>The type as the procedure writes it: a type of its own by its name, any other by its declaration.</summary>
        public string Shown => (IsTable || IsAlias || IsAssembly) && TypeName is not null
            ? TypeSchema is null ? TypeName : $"{TypeSchema}.{TypeName}"
            : IsCursor ? "cursor" : Declaration;

        /// <summary>Whether a typed SqlParameter can carry a value of the type; NULL goes for xml and sql_variant too.</summary>
        public bool TakesValue => !IsTable && !IsCursor && !IsAssembly && KeyFamilies.ContainsKey(BaseType);

        public bool TakesNull => TakesValue || (!IsTable && !IsCursor && !IsAssembly && BaseType is "xml" or "sql_variant");

        public string Signature => $"{Name} {Shown}{(IsOutput ? " OUTPUT" : "")}{(IsTable ? " READONLY" : "")}";
    }

    /// <summary>What was passed for one parameter, as the answer reports it, and what is sent for it.</summary>
    private sealed record PassedParameter(DeclaredParameter Declared, string Passed, string? Value, SqlParameter? Sent);

    /// <summary>
    /// Compiles one procedure for the given values, or one SELECT, under SET SHOWPLAN_XML ON, and summarizes the
    /// plan. Exactly one of <paramref name="procedure"/> and <paramref name="query"/> is given.
    /// </summary>
    public string GetEstimatedPlan(
        string? procedure, string? schema, string? parameters, string? query, int statement, int maxOperators)
    {
        CheckRange(maxOperators, 1, 200, "max_operators", 40);
        if (statement < 0)
            throw new ToolInputException(
                $"'statement' is the number of one statement, from 1; {statement} was given.",
                "Omit it, or pass 0, for every statement.",
                new { statement = 0 });

        if ((procedure is null) == (query is null))
            throw new ToolInputException(
                procedure is null
                    ? "Give either 'procedure', with its values in 'parameters', or 'query', the SELECT to compile."
                    : "Give 'procedure' or 'query', not both.",
                "'procedure' compiles every statement of a stored procedure for the values in 'parameters'; 'query' "
                + "compiles one SELECT with its values written in it.",
                new { procedure = "AutoRegisterEquity", schema = "AutoRegister", parameters = "@referenceDate = '2026-11-27', @registerType = 'e'" });

        if (procedure is null && (schema is not null || parameters is not null))
            throw new ToolInputException(
                "'schema' and 'parameters' go with 'procedure'.",
                "A query names its own objects and writes its values in its text, as in "
                + "WHERE ReferenceDate = '2026-11-27'.",
                null);

        if (procedure is not null) ValidateIdentifier(procedure, nameof(procedure));
        if (schema is not null) ValidateIdentifier(schema, nameof(schema));

        // The free text is read before anything is sent: a query must be one SELECT that only reads, and the
        // parameters a list of literal values, which are never sent as text.
        var arguments = parameters is null ? [] : ClauseValidator.RequireArgumentList(parameters);
        var names = query is null ? null : ClauseValidator.RequireSelectQuery(query);

        using var conn = OpenConnection();
        var access = ReadShowplanAccess(conn);
        if (!access.Granted) throw MissingShowplan(access);
        var settings = ReadCompileSettings(conn);

        Dictionary<string, object?> source;
        List<string> plans;
        if (procedure is not null)
        {
            var target = ResolveProcedure(conn, procedure, schema);
            if (!target.CanExecute) throw MissingExecute(target, access.User);
            var declared = ReadDeclaredParameters(conn, target.ObjectId);
            var passed = PassArguments(conn, target, declared, arguments);

            try
            {
                plans = CompileUnderShowplan(conn, () =>
                {
                    var cmd = CreateCommand(conn, target.Quoted);
                    cmd.CommandType = CommandType.StoredProcedure;
                    foreach (var p in passed.Where(p => p.Sent is not null)) cmd.Parameters.Add(p.Sent!);
                    return cmd;
                });
            }
            catch (SqlException ex)
            {
                throw CompileFailure(ex, target, declared);
            }

            source = new Dictionary<string, object?>
            {
                ["kind"] = "estimated",
                ["mode"] = "procedure",
                ["procedure"] = $"{target.Schema}.{target.Name}",
                ["parameters"] = passed.Select(p => new Dictionary<string, object?>
                {
                    ["name"] = p.Declared.Name,
                    ["type"] = p.Declared.Shown,
                    ["output"] = p.Declared.IsOutput ? true : null,
                    ["passed"] = p.Passed,
                    ["value"] = p.Value
                }.Where(kv => kv.Value is not null).ToDictionary()).ToList()
            };
        }
        else
        {
            // Asked before SHOWPLAN is on: under it, this check would come back as a plan and find nothing.
            RefuseNamesReadAsRefusedFunctions(conn, ("query", names!));
            try
            {
                plans = CompileUnderShowplan(conn, () => CreateCommand(conn, query!));
            }
            catch (SqlException ex)
            {
                throw CompileFailure(ex, null, null);
            }

            source = new Dictionary<string, object?>
            {
                ["kind"] = "estimated",
                ["mode"] = "query",
                ["query_text"] = query!.Length <= EchoLength ? query : query[..EchoLength] + "…",
                ["query_length"] = query.Length
            };
        }

        if (plans.Count == 0)
            throw new ToolInputException(
                "SQL Server compiled the call but returned no plan for it.",
                "Nothing in the call is wrong as far as SQL Server said. A procedure made only of dynamic SQL "
                + "(EXEC of a string, sp_executesql) has nothing to compile before it runs; pass its statements in "
                + "'query' instead.",
                null);

        var fromCache = ShowplanSummary.FromPlanCache(plans);
        source["note"] = CompileNote(settings, fromCache);
        return EstimatedPlanAnswer(source, plans, settings, fromCache, statement, maxOperators);
    }

    private static string EstimatedPlanAnswer(
        Dictionary<string, object?> source, List<string> plans, CompileSettings settings, bool fromCache, int statement,
        int maxOperators)
    {
        var changed = ShowplanSummary.StatisticsUpdatedSince(plans, settings.Started);
        Dictionary<string, object?> summary;
        try
        {
            summary = ShowplanSummary.Summarize(plans, maxOperators, statement);
        }
        catch (ToolInputException ex) when (changed.Count > 0)
        {
            // A 'statement' past the last one is only known once the plans are in, and the compilation that made them
            // may already have changed statistics, which every answer names.
            throw new ToolInputException(ex.Message,
                $"{ex.Hint} The compilation still changed statistics: {string.Join(", ", changed)}.", ex.Example);
        }

        var result = new Dictionary<string, object?> { ["source"] = source };
        if (fromCache) result["plan_from_cache"] = true;
        result["plan_xml_length"] = plans.Sum(p => p.Length);
        result["statistics_options"] = new Dictionary<string, object?>
        {
            ["auto_create"] = settings.AutoCreate,
            ["auto_update"] = settings.AutoUpdate,
            ["auto_update_async"] = settings.AutoUpdateAsync
        };
        if (changed.Count > 0) result["statistics_changed_by_compile"] = changed;
        foreach (var (key, value) in summary) result[key] = value;

        var shown = summary["statements"] as List<Dictionary<string, object?>> ?? [];
        var notes = new List<string>();
        if (fromCache) notes.Add(PlanFromCacheNote);
        if (summary["statements_truncated"] is true)
            notes.Add($"The plan holds {summary["statement_count"]} statements: 'statements' shows the "
                      + $"{ShowplanSummary.MaxStatements} costliest, in the order they run, and 'statement_index' lists every "
                      + "one. Pass a statement_number as 'statement' for that statement alone.");
        if (shown.Any(s => s.ContainsKey("temporary_tables"))) notes.Add(TemporaryTablesNote);
        if (shown.Any(s => s.ContainsKey("called_procedure"))) notes.Add(CalledProcedureNote);
        if (changed.Count > 0) notes.Add(StatisticsChangedNote);
        if (notes.Count > 0) result["notes"] = notes;

        return JsonSerializer.Serialize(result);
    }

    /// <summary>What the answer says about how the plan was made, and what compiling may have done to statistics.</summary>
    private static string CompileNote(CompileSettings settings, bool fromCache)
    {
        const string Create = "a column the statements filter or join on gets a statistic if it has none";
        const string Async = "with AUTO_UPDATE_STATISTICS_ASYNC on, a stale statistic is used as it is and its update "
                             + "queued, so the next compilation may see newer statistics";
        const string Sync = "a stale statistic is updated before the plan uses it";

        var statistics = (settings.AutoCreate, settings.AutoUpdate, settings.AutoUpdateAsync) switch
        {
            (false, false, _) =>
                "AUTO_CREATE_STATISTICS and AUTO_UPDATE_STATISTICS are off in this database, so compiling changed no statistic.",
            (true, false, _) =>
                $"Compiling can still create statistics, as running would: {Create} (AUTO_UPDATE_STATISTICS is off, "
                + "so none is updated).",
            (false, true, false) => $"Compiling can still update statistics, as running would: {Sync}.",
            (false, true, true) => $"Compiling can still update statistics, as running would: {Async}.",
            (true, true, false) => $"Compiling can still change statistics, as running would: {Create}, and {Sync}.",
            (true, true, true) => $"Compiling can still change statistics, as running would: {Create}, at once, and {Async}."
        };

        // A deterministic CLR function with constant arguments is the only code SQL Server runs while it compiles,
        // folding the call into a constant.
        return fromCache
            ? "Asked for under SET SHOWPLAN_XML ON: nothing ran, and SQL Server answered with the plan in its plan cache "
              + "rather than compiling one (see plan_from_cache). " + statistics
            : "Compiled under SET SHOWPLAN_XML ON: nothing ran (but for a deterministic CLR function with constant "
              + "arguments, which SQL Server evaluates while it compiles), and the plan was neither cached nor recorded by "
              + "the Query Store. " + statistics;
    }

    /// <summary>Whether the login may compile plans here, and what refuses it when it may not.</summary>
    internal ShowplanAccess ReadShowplanAccess(SqlConnection conn)
    {
        // The database name goes quoted, as in ProbeAccess: unquoted, a name with a dot answers 0 even for sysadmin.
        using var cmd = CreateCommand(conn, """
            SELECT CAST(ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), 'DATABASE', 'SHOWPLAN'), 0) AS bit),
                   CAST(ISNULL(HAS_PERMS_BY_NAME(NULL, NULL, 'ALTER TRACE'), 0) AS bit),
                   USER_NAME();
            SELECT DISTINCT USER_NAME(dp.grantee_principal_id)
            FROM sys.database_permissions dp
            WHERE dp.class = 0
              AND dp.permission_name = 'SHOWPLAN'
              AND dp.state = 'D'
              AND dp.grantee_principal_id IN (SELECT principal_id FROM sys.user_token)
            ORDER BY 1;
            """);
        using var reader = cmd.ExecuteReader();
        reader.Read();
        var granted = reader.GetBoolean(0);
        var alterTrace = reader.GetBoolean(1);
        var user = reader.IsDBNull(2) ? "" : reader.GetString(2);

        var deniedTo = new List<string>();
        if (reader.NextResult())
            while (reader.Read())
                if (!reader.IsDBNull(0)) deniedTo.Add(reader.GetString(0));

        return new ShowplanAccess(granted, alterTrace, deniedTo, user);
    }

    /// <summary>
    /// The failure for a login SQL Server will not compile plans for. A DENY, which no GRANT lifts, is told
    /// apart from a GRANT that is missing.
    /// </summary>
    internal static ToolInputException MissingShowplan(ShowplanAccess access)
    {
        if (access.DeniedTo.Count > 0)
            return new ToolInputException(
                "Compiling a plan needs SHOWPLAN on the database, and it is denied here to "
                + $"{string.Join(", ", access.DeniedTo.Select(QuoteName))}.",
                "No GRANT lifts a DENY: the database owner has to revoke it. " + CheckPermissionsHint,
                null);

        if (access.AlterTrace)
            return new ToolInputException(
                "Compiling a plan needs SHOWPLAN on the database. This login holds ALTER TRACE on the server, which "
                + "implies it, so a DENY in this database takes it away.",
                $"A DENY of SHOWPLAN, to {QuoteName(access.User)}, a role it belongs to, or public, wins over every "
                + "GRANT: the database owner has to revoke it. " + CheckPermissionsHint,
                null);

        return new ToolInputException(
            "Compiling a plan needs SHOWPLAN on the database, which this login lacks.",
            $"GRANT SHOWPLAN TO {QuoteName(access.User)}; run in the database, gives it, and ALTER TRACE on the server "
            + "implies it. SHOWPLAN lets the login see plans and changes no data. If a DENY of it applies to the login, "
            + "a GRANT does not lift it: the DENY has to be revoked. " + CheckPermissionsHint,
            null);
    }

    private static ToolInputException MissingExecute(EstimatedProcedure target, string user) =>
        new($"Compiling a procedure needs EXECUTE on it, and this login lacks EXECUTE on {target.Quoted}.",
            $"GRANT EXECUTE ON {target.Quoted} TO {QuoteName(user)}; gives it, unless a DENY of it applies, but EXECUTE "
            + "also lets the login run the procedure, outside this server, with every change it makes. Without it, "
            + "compile the procedure's statements one at a time in 'query', with their parameters written as literal "
            + "values; that needs only SELECT on what they read.",
            null);

    private CompileSettings ReadCompileSettings(SqlConnection conn)
    {
        // The database a connection is in is always visible in sys.databases, whatever the login holds.
        using var cmd = CreateCommand(conn, """
            SELECT d.is_auto_create_stats_on, d.is_auto_update_stats_on, d.is_auto_update_stats_async_on, SYSDATETIME()
            FROM sys.databases d
            WHERE d.database_id = DB_ID();
            """);
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return new CompileSettings(reader.GetBoolean(0), reader.GetBoolean(1), reader.GetBoolean(2), reader.GetDateTime(3));
    }

    /// <summary>
    /// The procedure the call names, of any kind list_procedures lists (sys.procedures), so that one that is not
    /// T-SQL is refused for what it is rather than reported as invisible.
    /// </summary>
    private EstimatedProcedure ResolveProcedure(SqlConnection conn, string name, string? schema)
    {
        using var cmd = CreateCommand(conn, """
            SELECT p.object_id, s.name, p.name,
                   CAST(ISNULL(HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(p.name), 'OBJECT', 'EXECUTE'), 0) AS bit),
                   p.type
            FROM sys.procedures p
            JOIN sys.schemas s ON s.schema_id = p.schema_id
            WHERE p.name = @name
              AND (@schema IS NULL OR s.name = @schema)
            ORDER BY s.name;
            """);
        cmd.Parameters.AddWithValue("@name", name);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);

        var found = new List<EstimatedProcedure>();
        using (var reader = cmd.ExecuteReader())
            while (reader.Read())
                found.Add(new EstimatedProcedure(reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetBoolean(3),
                    reader.GetString(4).Trim()));

        if (found.Count == 1)
            return found[0].Type == "P" ? found[0] : throw NotTransactSql(found[0]);

        if (found.Count > 1)
            throw new ToolInputException(
                $"Procedures named '{name}' exist in more than one schema: {string.Join(", ", found.Select(f => f.Schema))}.",
                "Pass the one meant in 'schema'.",
                new { procedure = name, schema = found[0].Schema });

        var where = schema is null ? "" : $" in schema '{schema}'";
        throw new ToolInputException(
            $"No stored procedure named '{name}'{where} is visible to this login.",
            "SQL Server hides, without an error, a procedure the login holds no permission on (EXECUTE on it, or VIEW "
            + "DEFINITION on the database). list_procedures lists the ones it can see. " + CheckPermissionsHint,
            null);
    }

    /// <summary>
    /// The refusal for a procedure whose code is not T-SQL: SQL Server has no plan to compile for it. Measured on
    /// SQL Server 2025, a CLR procedure under SHOWPLAN comes back as the EXECUTE alone, with no plan.
    /// </summary>
    internal static ToolInputException NotTransactSql(string quoted, string type)
    {
        var kind = type switch
        {
            "PC" => "a CLR procedure: its code is .NET, run by SQL Server's CLR, and SQL Server compiles no plan for it",
            "X" => "an extended stored procedure: its code is a DLL, and SQL Server compiles no plan for it",
            "RF" => "a replication filter procedure, which only replication runs",
            _ => $"a procedure of type {type}, which get_estimated_plan does not compile"
        };
        return new ToolInputException(
            $"{quoted} is {kind}.",
            "get_estimated_plan compiles T-SQL procedures. Compile the queries this one sends to SQL Server, if any, "
            + "one at a time in 'query'.",
            null);
    }

    private static ToolInputException NotTransactSql(EstimatedProcedure procedure) =>
        NotTransactSql(procedure.Quoted, procedure.Type);

    private List<DeclaredParameter> ReadDeclaredParameters(SqlConnection conn, int objectId)
    {
        // is_readonly marks a table-valued parameter, the only kind that can be READONLY; sys.types may hide a
        // user-defined type from the login, so it is joined only for names.
        using var cmd = CreateCommand(conn, """
            SELECT p.name, TYPE_NAME(p.system_type_id), TYPE_NAME(p.user_type_id), SCHEMA_NAME(t.schema_id),
                   p.max_length, p.precision, p.scale, p.is_output, p.is_readonly, p.is_cursor_ref,
                   CAST(ISNULL(t.is_assembly_type, 0) AS bit), CAST(ISNULL(t.is_user_defined, 0) AS bit)
            FROM sys.parameters p
            LEFT JOIN sys.types t ON t.user_type_id = p.user_type_id
            WHERE p.object_id = @objectId AND p.parameter_id > 0
            ORDER BY p.parameter_id;
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);

        var declared = new List<DeclaredParameter>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var isTable = reader.GetBoolean(8);
            var isAssembly = reader.GetBoolean(10);
            declared.Add(new DeclaredParameter(
                reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetInt16(4),
                reader.GetByte(5),
                reader.GetByte(6),
                reader.GetBoolean(7),
                isTable,
                reader.GetBoolean(9),
                isAssembly,
                reader.GetBoolean(11) && !isTable && !isAssembly));
        }

        return declared;
    }

    /// <summary>
    /// Matches the values of 'parameters' to the procedure's parameters, as an EXEC would, and converts each to
    /// its parameter's type. A parameter the list leaves out, or gives DEFAULT, is left out of the call, so the
    /// procedure's default applies (and SQL Server refuses the call, error 201, when there is none); an OUTPUT one
    /// left out is passed as NULL where its type can carry one, which is what the variable a caller hands it usually
    /// holds; a table-valued one cannot be given a value, and compiles empty.
    /// </summary>
    private List<PassedParameter> PassArguments(
        SqlConnection conn, EstimatedProcedure target, List<DeclaredParameter> declared, IReadOnlyList<ProcedureArgument> arguments)
    {
        var name = $"{target.Schema}.{target.Name}";
        if (arguments.Count > 0 && declared.Count == 0)
            throw new ToolInputException(
                $"{name} takes no parameters, and 'parameters' gives {arguments.Count}.",
                "Leave 'parameters' empty.",
                new { procedure = target.Name, schema = target.Schema });

        var given = new ProcedureArgument?[declared.Count];
        var position = 0;
        foreach (var argument in arguments)
        {
            int index;
            if (argument.Name is null)
            {
                index = position++;
                if (index >= declared.Count)
                    throw new ToolInputException(
                        $"'parameters' gives {arguments.Count(a => a.Name is null)} values in order, and {name} declares "
                        + $"{declared.Count} parameters.",
                        $"Its parameters are {Signature(declared)}.",
                        new { parameters = ExampleArguments(declared) });
            }
            else
            {
                index = FindParameter(declared, argument.Name) ?? throw new ToolInputException(
                    $"{name} has no parameter {argument.Name}.",
                    $"Its parameters are {Signature(declared)}.",
                    new { parameters = ExampleArguments(declared) });
            }

            if (given[index] is not null)
                throw new ToolInputException(
                    $"'parameters' gives {declared[index].Name} more than once.",
                    "Give each parameter once, by name or by position.",
                    new { parameters = ExampleArguments(declared) });
            given[index] = argument;
        }

        var passed = new List<PassedParameter>();
        for (var i = 0; i < declared.Count; i++)
            passed.Add(Pass(conn, declared[i], given[i]));
        return passed;
    }

    private PassedParameter Pass(SqlConnection conn, DeclaredParameter parameter, ProcedureArgument? argument)
    {
        if (parameter.IsTable)
        {
            if (argument is null or { Kind: ProcedureArgumentKind.Default })
                return new PassedParameter(parameter, "empty table", null, null);
            throw new ToolInputException(
                $"{parameter.Name} is a table-valued parameter ({parameter.Shown}), which cannot be given a value here.",
                "Leave it out: SQL Server then compiles the procedure with it empty, and estimates the statements that "
                + "read it for an empty table.",
                null);
        }

        switch (argument?.Kind)
        {
            case null when parameter.IsOutput && parameter.TakesNull:
                return new PassedParameter(parameter, "NULL (OUTPUT, not given)", null, Typed(parameter, DBNull.Value));

            case null or ProcedureArgumentKind.Default:
                return new PassedParameter(parameter, "default", null, null);

            case ProcedureArgumentKind.Null when parameter.TakesNull:
                return new PassedParameter(parameter, "NULL", null, Typed(parameter, DBNull.Value));

            case ProcedureArgumentKind.Value when parameter.TakesValue:
                var comparison = CompareAs(parameter.BaseType, parameter.Declaration, parameter.Scale, collation: null)!;
                var text = argument!.Text!;
                // An EXEC reads an unquoted value as a number or as binary, and passes the text of that to a text
                // parameter: 007 as '7', 0x41 as 'A'. Refused rather than guessed at.
                if (comparison.Family == KeyFamily.Text && !argument.Quoted)
                    throw new ToolInputException(
                        $"'parameters' gives {parameter.Name}, of type {parameter.Shown}, the value {text} without quotes.",
                        $"Put text in quotes, as in {parameter.Name} = '{text}'. Without them SQL Server reads the value as "
                        + "a number or as binary first, and passes the text of that: 007 would arrive as '7', and 0x41 as 'A'.",
                        new { parameters = $"{parameter.Name} = '{text}'" });
                var typed = ConvertValue(conn, text, comparison, ConversionUse.Parameter(parameter.Name));
                // Text and binary go as written, which the conversion showed SQL Server keeps whole (it echoes at most
                // 8,000 bytes of a (max) value); the rest as SQL Server read them.
                var (value, shown) = comparison.Family switch
                {
                    KeyFamily.Text => ((object)text, text),
                    KeyFamily.Binary => BinaryValue(text),
                    _ => (typed!, FormatHistogramKey(typed, parameter.BaseType) ?? text)
                };
                return new PassedParameter(parameter, "value",
                    shown.Length <= EchoLength ? shown : shown[..EchoLength] + "…", Typed(parameter, value));

            default:
                throw new ToolInputException(
                    $"{parameter.Name} is of type {parameter.Shown}, which get_estimated_plan cannot pass "
                    + (argument!.Kind == ProcedureArgumentKind.Null ? "NULL to." : "a value to."),
                    parameter.TakesNull
                        ? "Pass it NULL, or leave it out so that its default applies."
                        : "Leave it out, so that its default applies. " + NoValueOfItsTypeHint,
                    null);
        }
    }

    /// <summary>For a parameter of a type get_estimated_plan can pass neither a value nor NULL to.</summary>
    private const string NoValueOfItsTypeHint =
        "If it has no default, get_estimated_plan cannot compile the procedure; compile the statements that matter one "
        + "at a time in 'query' instead, with their parameters written as literal values.";

    /// <summary>
    /// The bytes of a 0x hexadecimal that SQL Server read with style 1, which ignores what follows the digits, such as
    /// trailing spaces ('0xAB01 '), and those bytes written back as 0x hexadecimal.
    /// </summary>
    private static (object Value, string Shown) BinaryValue(string text)
    {
        var digits = text.AsSpan(2);
        var end = digits.IndexOfAnyExcept("0123456789ABCDEFabcdef");
        var bytes = Convert.FromHexString(end < 0 ? digits : digits[..end]);
        return (bytes, "0x" + Convert.ToHexString(bytes));
    }

    /// <summary>The parameter a name stands for: the one of that exact name, or else the only one that differs from it in case alone.</summary>
    private static int? FindParameter(List<DeclaredParameter> declared, string name)
    {
        var exact = declared.FindIndex(p => string.Equals(p.Name, name, StringComparison.Ordinal));
        if (exact >= 0) return exact;
        var loose = declared.Select((p, i) => (p, i))
            .Where(x => string.Equals(x.p.Name, name, StringComparison.OrdinalIgnoreCase)).ToList();
        return loose.Count == 1 ? loose[0].i : null;
    }

    private static string Signature(List<DeclaredParameter> declared) =>
        string.Join(", ", declared.Select(p => p.Signature));

    /// <summary>
    /// A 'parameters' list for these parameters, with a value of the right form for each; a parameter that can take
    /// neither a value nor NULL, as a table-valued one, is left out.
    /// </summary>
    private static string ExampleArguments(List<DeclaredParameter> declared) =>
        string.Join(", ", declared.Where(p => p.TakesNull).Select(p => $"{p.Name} = {SampleLiteral(p)}"));

    private static string SampleLiteral(DeclaredParameter parameter) =>
        !parameter.TakesValue ? "NULL"
        : KeyFamilies[parameter.BaseType] switch
        {
            KeyFamily.Temporal => "'2026-11-27'",
            KeyFamily.Text => "'text'",
            KeyFamily.Binary => "0x00",
            KeyFamily.Guid => "'6F9619FF-8B86-D011-B42D-00C04FC964FF'",
            KeyFamily.Bit => "1",
            _ => "1"
        };

    /// <summary>A parameter of the procedure's declared type, carrying <paramref name="value"/>.</summary>
    private static SqlParameter Typed(DeclaredParameter parameter, object value)
    {
        var sent = new SqlParameter(parameter.Name, SqlTypeOf(parameter.BaseType))
        {
            Value = value,
            Direction = parameter.IsOutput ? ParameterDirection.InputOutput : ParameterDirection.Input
        };
        switch (parameter.BaseType)
        {
            case "char" or "varchar" or "binary" or "varbinary":
                sent.Size = parameter.MaxLength;
                break;
            case "nchar" or "nvarchar":
                sent.Size = parameter.MaxLength < 0 ? -1 : parameter.MaxLength / 2;
                break;
            case "decimal" or "numeric":
                sent.Precision = parameter.Precision;
                sent.Scale = parameter.Scale;
                break;
            case "datetime2" or "datetimeoffset" or "time":
                sent.Scale = parameter.Scale;
                break;
        }
        return sent;
    }

    private static SqlDbType SqlTypeOf(string baseType) => baseType switch
    {
        "bigint" => SqlDbType.BigInt,
        "int" => SqlDbType.Int,
        "smallint" => SqlDbType.SmallInt,
        "tinyint" => SqlDbType.TinyInt,
        "bit" => SqlDbType.Bit,
        "decimal" or "numeric" => SqlDbType.Decimal,
        "money" => SqlDbType.Money,
        "smallmoney" => SqlDbType.SmallMoney,
        "float" => SqlDbType.Float,
        "real" => SqlDbType.Real,
        "date" => SqlDbType.Date,
        "datetime" => SqlDbType.DateTime,
        "datetime2" => SqlDbType.DateTime2,
        "smalldatetime" => SqlDbType.SmallDateTime,
        "datetimeoffset" => SqlDbType.DateTimeOffset,
        "time" => SqlDbType.Time,
        "char" => SqlDbType.Char,
        "varchar" => SqlDbType.VarChar,
        "nchar" => SqlDbType.NChar,
        "nvarchar" => SqlDbType.NVarChar,
        "binary" => SqlDbType.Binary,
        "varbinary" => SqlDbType.VarBinary,
        "uniqueidentifier" => SqlDbType.UniqueIdentifier,
        "xml" => SqlDbType.Xml,
        "sql_variant" => SqlDbType.Variant,
        _ => throw new InvalidOperationException($"No SqlDbType is known for type {baseType}.")
    };

    /// <summary>
    /// Turns SHOWPLAN on, proves it is on, and returns the plans <paramref name="command"/> compiles to; turns it
    /// off again whatever happens.
    /// </summary>
    internal List<string> CompileUnderShowplan(SqlConnection conn, Func<SqlCommand> command)
    {
        try
        {
            BeginShowplan(conn);
            using var cmd = command();
            return ReadPlans(cmd);
        }
        finally
        {
            EndShowplan(conn);
        }
    }

    /// <summary>
    /// Opens a transaction, turns SHOWPLAN on and proves it is on. The transaction changes nothing: SQL Server will
    /// not recover a session that has one, so if the session drops before the call is sent, SqlClient fails the call
    /// rather than send it on a recovered session where SHOWPLAN is off, which would run it.
    /// </summary>
    internal void BeginShowplan(SqlConnection conn)
    {
        using (var begin = CreateCommand(conn, "BEGIN TRANSACTION;"))
            begin.ExecuteNonQuery();
        using (var on = CreateCommand(conn, "SET SHOWPLAN_XML ON;"))
            on.ExecuteNonQuery();
        RequireShowplanOn(conn);
    }

    /// <summary>
    /// Refuses to go on unless SHOWPLAN is on: under it, SELECT 1 comes back as its plan, never as 1. It proves
    /// the mode, not the permission, since a statement that reads no object needs no SHOWPLAN.
    /// </summary>
    internal void RequireShowplanOn(SqlConnection conn)
    {
        using var cmd = CreateCommand(conn, "SELECT 1;");
        var plans = ReadPlans(cmd);
        if (plans.Count == 1 && ShowplanSummary.IsShowplan(plans[0])) return;

        throw new InvalidOperationException(
            "SET SHOWPLAN_XML ON did not take effect on this connection: a check query came back as rows rather than "
            + "as its plan, so nothing was sent to be compiled. Nothing in the call is wrong; report this.");
    }

    /// <summary>
    /// Turns SHOWPLAN off, rolls back the transaction <see cref="BeginShowplan"/> opened, and checks that a SELECT runs
    /// again. When any of it fails, the connection is cleared from the pool, so that it cannot serve another call with
    /// SHOWPLAN still on.
    /// </summary>
    internal void EndShowplan(SqlConnection conn)
    {
        try
        {
            using (var off = CreateCommand(conn, "SET SHOWPLAN_XML OFF;"))
                off.ExecuteNonQuery();
            // Under SHOWPLAN this batch would come back as two plans, the first of them read here as the scalar.
            using var check = CreateCommand(conn, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION; SELECT 1;");
            if (check.ExecuteScalar() is 1) return;
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            // Falls through to clearing the pool: a broken connection cannot be shown to be clean either.
        }

        SqlConnection.ClearPool(conn);
    }

    /// <summary>Every showplan document <paramref name="cmd"/> returns, from every result set.</summary>
    private static List<string> ReadPlans(SqlCommand cmd)
    {
        var plans = new List<string>();
        using var reader = cmd.ExecuteReader();
        do
        {
            while (reader.Read())
                if (reader.FieldCount == 1 && !reader.IsDBNull(0) && reader.GetValue(0) is string xml
                    && xml.StartsWith("<ShowPlanXML", StringComparison.Ordinal))
                    plans.Add(xml);
        } while (reader.NextResult());
        return plans;
    }

    /// <summary>
    /// The failure for a call SQL Server would not compile, told in terms of what to do next: a parameter without
    /// a default left out, a temporary table that only running creates, a database without SHOWPLAN.
    /// </summary>
    private static ToolInputException CompileFailure(
        SqlException ex, EstimatedProcedure? target, List<DeclaredParameter>? declared)
    {
        var hint = SqlErrorHint.For(ex);
        if (hint == SqlErrorHint.Timeout)
            return new ToolInputException(
                SqlErrorHint.Describe(ex),
                "Compiling took longer than this connection's command timeout (default_timeout_seconds, which "
                + "list_databases shows). A long procedure can take that long, and so can the statistics compiling "
                + "creates or updates on a large table. Compile the statements that matter one at a time in 'query', or "
                + "ask the user to raise default_timeout_seconds in the configuration.",
                null);
        if (hint == SqlErrorHint.Connection || hint == SqlErrorHint.Login)
            return new ToolInputException(SqlErrorHint.Describe(ex), hint, null);

        var errors = ex.Errors.Cast<SqlError>().ToList();
        var compiled = target?.Quoted ?? "the query";
        var message = $"SQL Server could not compile {compiled} (error {ex.Number}): {ex.Message}";

        if (target is not null && declared is not null && errors.FirstOrDefault(e => e.Number == 201) is { } missing)
        {
            var parameter = QuotedParameter.Match(missing.Message) is { Success: true } m ? m.Groups[1].Value : null;
            if (declared.FirstOrDefault(p => string.Equals(p.Name, parameter, StringComparison.OrdinalIgnoreCase)) is
                { TakesNull: false, IsTable: false } untyped)
                return new ToolInputException(
                    $"{target.Quoted} expects a value for {parameter}, which it declares without a default, and "
                    + $"get_estimated_plan can pass neither a value nor NULL of its type, {untyped.Shown}.",
                    "Compile the statements that matter one at a time in 'query' instead, with their parameters written "
                    + "as literal values.",
                    null);
            return new ToolInputException(
                parameter is null
                    ? $"{target.Quoted} expects a value for a parameter that has no default. {missing.Message}"
                    : $"{target.Quoted} expects a value for {parameter}, which it declares without a default.",
                $"Give it in 'parameters'. Its parameters are {Signature(declared)}; one with a default can be left out.",
                new { parameters = ExampleArguments(declared) });
        }

        if (target is not null && errors.FirstOrDefault(e => e.Number == 208 && QuotedTemporaryTable.IsMatch(e.Message)) is { } table)
            return new ToolInputException(
                $"SQL Server could not compile {target.Quoted} without running it: it uses the temporary table "
                + $"{QuotedTemporaryTable.Match(table.Message).Groups[1].Value}, which exists only once the statement "
                + "that creates it has run (a SELECT ... INTO, or the caller that creates it). SQL Server compiles a "
                + "procedure whole, so none of its statements got a plan.",
                QueryInsteadHint,
                null);

        if (target is not null && errors.Any(e => e.Number == 207))
            return new ToolInputException(
                message + " If the column is one an earlier statement adds, as ALTER TABLE ... ADD on a temporary table "
                + "does, it exists only once that statement has run, and SQL Server compiles a procedure whole.",
                QueryInsteadHint,
                null);

        if (errors.Any(e => e.Number == 262))
            return new ToolInputException(
                message,
                "Compiling needs SHOWPLAN in every database the statements read, and SQL Server refused it in the "
                + "database it names. " + CheckPermissionsHint,
                null);

        if (target is null && hint == SqlErrorHint.Syntax)
            return new ToolInputException(
                message,
                "The T-SQL parser of SQL Server 2025 read 'query', so this server most likely does not know syntax it "
                + "uses, from a newer version; check_permissions reports the server's version.",
                null);

        return new ToolInputException(
            message,
            hint == SqlErrorHint.Unknown
                ? "Check the names it uses with get_table_schema and list_procedures; SQL Server compiles every statement, "
                  + "so a mistake anywhere in them stops the whole plan."
                : hint,
            null);
    }
}
