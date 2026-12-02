// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// The Query Store's record of the queries a database ran: which got slower or changed plan, the plans a
/// query used and when, how each plan performed interval by interval, and what a plan does.
/// </summary>
/// <remarks>
/// <para>
/// All of it is in the sys.query_store_* views, which query_table can read one at a time; answering
/// "which query got slower, and since which plan" that way took about ten calls and a plan of 180,000
/// characters. These tools join the views, aggregate the intervals and summarize the plan.
/// </para>
/// <para>
/// The views need VIEW DATABASE STATE (VIEW DATABASE PERFORMANCE STATE from SQL Server 2022), which
/// VIEW SERVER STATE implies. Without it every view fails with error 262, so the permission is checked
/// first and the failure names the GRANT. The Query Store is off by default before SQL Server 2022, and
/// one that never recorded anything would answer every question with an empty list that reads as
/// "nothing regressed", so that is a failure too. One turned off after recording keeps its history, which
/// these tools still read, with a note that nothing newer was recorded.
/// </para>
/// <para>
/// Each Query Store interval counts in a window when it ends inside it, so the interval that straddles a
/// window's start counts in that window, and the window reaches back by up to one interval.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    private const int MaxListedQueries = 100;
    private const int MaxHistoryPlans = 20;
    private const int MaxHistoryRows = 400;
    private const int ListedTextLength = 300;
    private const int HistoryTextLength = 4000;
    private const int MaxTextPatternLength = 1000;

    private const string RecompileNote =
        "The Query Store keeps each plan's first and last compile time and its compile count, not every "
        + "recompilation: a change of plan shows as a change of plan_id between rows.";

    private const string HiddenModulesNote =
        "The login lacks VIEW DEFINITION on the database, so SQL Server hides the name of every procedure, function "
        + "and trigger it holds no permission on: a query such a module runs shows object null with its object_id, "
        + "and object_name cannot find the module.";

    private const string WindowNote =
        "Each Query Store interval counts in the window it ends in, so a window reaches back by up to one interval "
        + "(interval_length_minutes).";

    private sealed record QueryStoreState(
        Dictionary<string, object?> Header, string ServerOffset, int MajorVersion, bool ViewDefinition, List<string> Notes)
    {
        /// <summary>
        /// From SQL Server 2022 a parameter-sensitive query runs as variants, each a query of its own whose plans
        /// carry the runtime statistics; the parent is the query a caller knows, so the variants count under it.
        /// </summary>
        public bool HasVariants => MajorVersion >= 16;

        /// <summary>The query a plan's statistics count under: its parent when it is a variant.</summary>
        public string QueryOf(string alias) =>
            HasVariants ? $"COALESCE(v.parent_query_id, {alias}.query_id)" : $"{alias}.query_id";

        /// <summary>The join <see cref="QueryOf"/> needs, on the alias of a view with a query_id.</summary>
        public string VariantJoin(string alias) =>
            HasVariants ? $"LEFT JOIN sys.query_store_query_variant v ON v.query_variant_query_id = {alias}.query_id" : "";
    }

    /// <summary>The SET options SQL Server records per compiled query, with their bits in set_options.</summary>
    private static readonly (string Name, long Bit)[] SetOptionBits =
    [
        ("ANSI_PADDING", 1), ("FORCEPLAN", 4), ("CONCAT_NULL_YIELDS_NULL", 8), ("ANSI_WARNINGS", 16),
        ("ANSI_NULLS", 32), ("QUOTED_IDENTIFIER", 64), ("ANSI_NULL_DFLT_ON", 128), ("ANSI_NULL_DFLT_OFF", 256),
        ("ARITHABORT", 4096), ("NUMERIC_ROUNDABORT", 8192)
    ];

    /// <summary>
    /// The options every common driver turns on; listing the ones that are off shows how a context differs.
    /// ARITHABORT is not among them: SSMS turns it on and the drivers leave it off, so it separates SSMS's
    /// copy of a query from the application's, and the 'on' list shows which one this is.
    /// </summary>
    private static readonly string[] UsualSetOptions =
        ["ANSI_NULLS", "ANSI_PADDING", "ANSI_WARNINGS", "CONCAT_NULL_YIELDS_NULL", "QUOTED_IDENTIFIER"];

    /// <summary>
    /// The views the Query Store tools read. Every database grants SELECT on them to public; a DENY or a REVOKE
    /// takes that away even from a login with the database permission. sys.query_store_query_variant exists only
    /// from SQL Server 2022.
    /// </summary>
    private static readonly string[] QueryStoreViews =
    [
        "database_query_store_options", "query_store_query", "query_store_query_text", "query_store_plan",
        "query_store_runtime_stats", "query_store_runtime_stats_interval", "query_store_wait_stats",
        "query_context_settings", "query_store_query_variant"
    ];

    private sealed record RegressionMetric(string Average, string Maximum, string Deviation, string Unit, double Scale);

    private static readonly Dictionary<string, RegressionMetric> RegressionMetrics = new(StringComparer.OrdinalIgnoreCase)
    {
        ["duration"] = new("avg_duration", "max_duration", "stdev_duration", "ms", 0.001),
        ["cpu"] = new("avg_cpu_time", "max_cpu_time", "stdev_cpu_time", "ms", 0.001),
        ["logical_reads"] = new("avg_logical_io_reads", "max_logical_io_reads", "stdev_logical_io_reads", "8 KB pages", 1),
        ["physical_reads"] = new("avg_physical_io_reads", "max_physical_io_reads", "stdev_physical_io_reads", "8 KB pages", 1)
    };

    /// <summary>
    /// Checks the login may read the Query Store and that this database has one with something in it, and
    /// reads its options: every answer carries them, since how much history exists depends on them.
    /// </summary>
    private QueryStoreState OpenQueryStore(SqlConnection conn)
    {
        var probe = ProbeAccess(conn);
        if (!probe.ReadDatabaseState) throw MissingDatabaseState(conn, probe);

        var denied = DeniedQueryStoreViews(conn);
        if (denied.Count > 0)
            throw new ToolInputException(
                $"SELECT on {string.Join(", ", denied.Select(v => "sys." + v))} is denied to this login, or was revoked "
                + $"from public, so the Query Store cannot be read even with {DatabaseStatePermission(probe.ProductMajorVersion)}.",
                "Every database grants SELECT on the Query Store views to public. A DENY on them (to the login, a role "
                + "it belongs to, or public) or a REVOKE from public takes that away, and no GRANT to the login lifts a "
                + "DENY: the database owner has to revoke it, or grant SELECT to public again.",
                null);

        var header = new Dictionary<string, object?>();
        string offset;
        using (var cmd = CreateCommand(conn, """
            SELECT actual_state_desc, desired_state_desc, readonly_reason, current_storage_size_mb, max_storage_size_mb,
                   interval_length_minutes, stale_query_threshold_days, query_capture_mode_desc,
                   size_based_cleanup_mode_desc, wait_stats_capture_mode_desc,
                   DATENAME(TZOFFSET, SYSDATETIMEOFFSET())
            FROM sys.database_query_store_options;
            """))
        using (var reader = cmd.ExecuteReader())
        {
            if (!reader.Read())
                throw new ToolInputException(
                    "This database has no Query Store: SQL Server keeps none in master or tempdb (nor, on SQL Server "
                    + "2019, in model).",
                    "The Query Store tools read the Query Store of a user database; pass the name under which that "
                    + "database is registered. list_databases lists them.",
                    null);

            string[] names =
            [
                "actual_state", "desired_state", "readonly_reason", "current_storage_size_mb", "max_storage_size_mb",
                "interval_length_minutes", "stale_query_threshold_days", "query_capture_mode",
                "size_based_cleanup_mode", "wait_stats_capture_mode"
            ];
            for (var i = 0; i < names.Length; i++)
                header[names[i]] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            offset = reader.GetString(10);
        }
        header["time_zone_offset"] = offset;

        var notes = QueryStoreNotes(header).ToList();
        if (header["actual_state"] as string == "OFF")
        {
            // OFF stops the recording but keeps what was recorded, and the views still return it.
            using var cmd = CreateCommand(conn, """
                SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.query_store_query) THEN 1 ELSE 0 END,
                       (SELECT MAX(end_time) FROM sys.query_store_runtime_stats_interval);
                """);
            using var reader = cmd.ExecuteReader();
            reader.Read();
            if (reader.GetInt32(0) == 0)
                throw new ToolInputException(
                    "The Query Store is OFF in this database and holds no history of queries or plans to read.",
                    "Turning it on (ALTER DATABASE ... SET QUERY_STORE = ON) is the database owner's decision, and history "
                    + "starts from then. It is off by default before SQL Server 2022, and a restored or upgraded database "
                    + "keeps the setting it had. get_optimizer_settings shows the Query Store options.",
                    null);

            notes.Add(reader.IsDBNull(1)
                ? "What the Query Store recorded before it was turned off is still there, and is what this answer reads."
                : "What the Query Store recorded before it was turned off is still there, and is what this answer reads; "
                  + $"its last interval ended at {FormatTime(reader.GetDateTimeOffset(1))}, so a window after that finds nothing.");
        }

        if (!probe.ViewDefinition) notes.Add(HiddenModulesNote);
        return new QueryStoreState(header, offset, probe.ProductMajorVersion, probe.ViewDefinition, notes);
    }

    /// <summary>
    /// The failure for a login the Query Store views refuse. Holding the server permission, which implies the
    /// database one, it can only be refused by a DENY in this database, and then a GRANT would change nothing.
    /// </summary>
    private ToolInputException MissingDatabaseState(SqlConnection conn, AccessProbe probe)
    {
        var permission = DatabaseStatePermission(probe.ProductMajorVersion);
        var serverPermission = ServerStatePermission(probe.ProductMajorVersion);
        string user;
        using (var cmd = CreateCommand(conn, "SELECT USER_NAME();"))
            user = Convert.ToString(cmd.ExecuteScalar(), CultureInfo.InvariantCulture) ?? "";

        if (probe.ReadServerState)
            return new ToolInputException(
                $"Reading the Query Store needs {permission} on the database. This login holds {serverPermission} on the "
                + "server, which implies it, so a DENY in this database takes it away.",
                $"A DENY of {permission} or VIEW DATABASE STATE, to {QuoteName(user)}, a role it belongs to, or public, "
                + "wins over every GRANT: the database owner has to revoke it. " + CheckPermissionsHint,
                null);

        return new ToolInputException(
            $"Reading the Query Store needs {permission} on the database, which this login lacks.",
            $"GRANT {permission} TO {QuoteName(user)}; run in the database, gives it, and so does {serverPermission} "
            + "on the server. If a DENY of it applies to the login, a GRANT does not lift it: the DENY has to be revoked. "
            + CheckPermissionsHint,
            null);
    }

    /// <summary>The Query Store views the login may not SELECT.</summary>
    internal List<string> DeniedQueryStoreViews(SqlConnection conn) => DeniedViews(conn, QueryStoreViews);

    /// <summary>
    /// The views of the sys schema, among <paramref name="views"/>, that exist on this server and that the login
    /// may not SELECT. HAS_PERMS_BY_NAME answers 0, not NULL, for a view that does not exist, as
    /// sys.query_store_query_variant before SQL Server 2022, which would read as a DENY; so a view counts only
    /// where OBJECT_ID finds it, which a DENY does not stop it from doing (both measured on SQL Server 2019 and
    /// 2025). The names are written into the query, so they come from this class, never from a tool's parameters.
    /// </summary>
    internal List<string> DeniedViews(SqlConnection conn, IEnumerable<string> views)
    {
        var list = string.Join(", ", views.Select(v => $"('{v}')"));
        return ReadStrings(conn, $"""
            SELECT v.name
            FROM (VALUES {list}) v(name)
            WHERE OBJECT_ID('sys.' + v.name) IS NOT NULL
              AND HAS_PERMS_BY_NAME('sys.' + v.name, 'OBJECT', 'SELECT') = 0
            ORDER BY v.name;
            """);
    }

    #region find_query_store_queries

    public string FindQueryStoreQueries(string? textPattern, string? objectName, string? schema, int days, int top)
    {
        CheckRange(days, 1, 3650, "days", 7);
        CheckRange(top, 1, MaxListedQueries, "top", 20);
        if (textPattern is { Length: > MaxTextPatternLength })
            throw new ToolInputException(
                $"'text_pattern' is at most {MaxTextPatternLength} characters; {textPattern.Length} were given.",
                "A distinctive fragment of the query, such as a table and a column name, is enough to find it.",
                new { text_pattern = "GenericSecurity" });
        if (schema is not null && objectName is null)
            throw new ToolInputException(
                "'schema' narrows 'object_name' and means nothing without it.",
                "Give object_name too, or leave schema empty. To find a statement by its text use text_pattern.",
                new { object_name = "LoadPrices", schema = "Feeder" });
        if (objectName is not null) ValidateIdentifier(objectName, "object_name");
        if (schema is not null) ValidateIdentifier(schema, nameof(schema));

        using var conn = OpenConnection();
        var store = OpenQueryStore(conn);

        var objectFilter = "";
        if (objectName is not null)
        {
            var ids = ResolveModuleIds(conn, objectName, schema, store.ViewDefinition);
            objectFilter = $"AND q.object_id IN ({string.Join(", ", ids)})";
        }

        using var cmd = CreateCommand(conn, $"""
            DECLARE @windowStart datetimeoffset = DATEADD(DAY, -@days, SYSDATETIMEOFFSET());
            WITH matched AS (
                SELECT DISTINCT {store.QueryOf("q")} AS query_id
                FROM sys.query_store_query q
                JOIN sys.query_store_query_text qt ON qt.query_text_id = q.query_text_id
                {store.VariantJoin("q")}
                WHERE (@pattern IS NULL OR qt.query_sql_text LIKE @pattern)
                  {objectFilter}
            ),
            totals AS (
                SELECT {store.QueryOf("p")} AS query_id,
                       SUM(rs.count_executions) AS executions,
                       COUNT(DISTINCT p.plan_id) AS plans_used,
                       SUM(rs.avg_duration * rs.count_executions) / 1000.0 AS total_duration_ms,
                       CAST(MAX(rs.max_duration) AS float) / 1000.0 AS max_duration_ms,
                       SUM(rs.avg_cpu_time * rs.count_executions) / 1000.0 AS total_cpu_ms,
                       SUM(rs.avg_logical_io_reads * rs.count_executions) AS total_logical_reads,
                       SUM(CASE WHEN rs.execution_type <> 0 THEN rs.count_executions ELSE 0 END) AS failed_executions
                FROM sys.query_store_plan p
                {store.VariantJoin("p")}
                JOIN sys.query_store_runtime_stats rs ON rs.plan_id = p.plan_id
                JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = rs.runtime_stats_interval_id
                WHERE i.end_time > @windowStart
                  AND {store.QueryOf("p")} IN (SELECT query_id FROM matched)
                GROUP BY {store.QueryOf("p")}
            )
            SELECT TOP (@limit)
                   m.query_id,
                   OBJECT_SCHEMA_NAME(q.object_id) AS object_schema,
                   OBJECT_NAME(q.object_id) AS object_name,
                   LEFT(qt.query_sql_text, {ListedTextLength}) AS query_text,
                   LEN(qt.query_sql_text) AS query_text_length,
                   (SELECT COUNT(*) FROM sys.query_store_plan p {store.VariantJoin("p")}
                    WHERE {store.QueryOf("p")} = m.query_id) AS plan_count,
                   ISNULL(t.executions, 0) AS executions,
                   ISNULL(t.plans_used, 0) AS plans_used,
                   t.total_duration_ms,
                   t.max_duration_ms,
                   t.total_cpu_ms,
                   t.total_logical_reads,
                   ISNULL(t.failed_executions, 0) AS failed_executions,
                   q.last_execution_time,
                   q.count_compiles,
                   q.last_compile_start_time,
                   q.object_id
            FROM matched m
            JOIN sys.query_store_query q ON q.query_id = m.query_id
            JOIN sys.query_store_query_text qt ON qt.query_text_id = q.query_text_id
            LEFT JOIN totals t ON t.query_id = m.query_id
            ORDER BY ISNULL(t.total_duration_ms, 0) DESC, q.last_execution_time DESC, m.query_id;
            """);
        cmd.Parameters.AddWithValue("@days", days);
        cmd.Parameters.AddWithValue("@limit", top + 1);
        cmd.Parameters.Add(new SqlParameter("@pattern", System.Data.SqlDbType.NVarChar, 4000) { Value = ContainsPattern(textPattern) });

        var queries = new List<Dictionary<string, object?>>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                var executions = Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture);
                var totalDuration = reader.IsDBNull(8) ? (double?)null : reader.GetDouble(8);
                var totalCpu = reader.IsDBNull(10) ? (double?)null : reader.GetDouble(10);
                var totalReads = reader.IsDBNull(11) ? (double?)null : reader.GetDouble(11);
                queries.Add(new Dictionary<string, object?>
                {
                    ["query_id"] = reader.GetInt64(0),
                    ["object"] = QualifiedName(reader, 1, 2),
                    ["object_id"] = ModuleId(reader, 16),
                    ["query_text"] = reader.IsDBNull(3) ? null : reader.GetString(3),
                    ["query_text_length"] = reader.IsDBNull(4) ? null : reader.GetValue(4),
                    ["plan_count"] = reader.GetInt32(5),
                    ["executions"] = executions,
                    ["plans_used"] = reader.GetInt32(7),
                    ["total_duration_ms"] = Round2(totalDuration),
                    ["avg_duration_ms"] = executions > 0 ? Round2(totalDuration / executions) : null,
                    ["max_duration_ms"] = reader.IsDBNull(9) ? null : Round2(reader.GetDouble(9)),
                    ["total_cpu_ms"] = Round2(totalCpu),
                    ["avg_cpu_ms"] = executions > 0 ? Round2(totalCpu / executions) : null,
                    ["total_logical_reads"] = Round2(totalReads),
                    ["avg_logical_reads"] = executions > 0 ? Round2(totalReads / executions) : null,
                    ["failed_executions"] = Convert.ToInt64(reader.GetValue(12), CultureInfo.InvariantCulture),
                    ["last_execution_time"] = reader.IsDBNull(13) ? null : reader.GetValue(13),
                    ["count_compiles"] = reader.IsDBNull(14) ? null : reader.GetValue(14),
                    ["last_compile_start_time"] = reader.IsDBNull(15) ? null : reader.GetValue(15)
                });
            }
        }

        var truncated = queries.Count > top;
        if (truncated) queries.RemoveRange(top, queries.Count - top);

        return JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["query_store"] = store.Header,
            ["window_days"] = days,
            ["order"] = "total duration in the window, then last execution",
            ["query_count"] = queries.Count,
            ["truncated"] = truncated,
            ["queries"] = queries,
            ["notes"] = new List<string>(store.Notes) { WindowNote }
        });
    }

    /// <summary>
    /// A LIKE pattern that finds <paramref name="text"/> as written anywhere in a query's text. Query text is full
    /// of brackets and underscores, which LIKE would read as wildcards: a pasted [dbo].[Orders] would then match
    /// one of d, b or o followed by a dot, and miss the query it came from.
    /// </summary>
    internal static object ContainsPattern(string? text)
    {
        if (string.IsNullOrEmpty(text)) return DBNull.Value;

        // The bracket first, since the other two escapes are brackets themselves.
        var escaped = text.Replace("[", "[[]").Replace("%", "[%]").Replace("_", "[_]");
        return $"%{escaped}%";
    }

    /// <summary>The procedures, functions and triggers called <paramref name="name"/>, whose statements the Query Store attributes to them.</summary>
    private List<int> ResolveModuleIds(SqlConnection conn, string name, string? schema, bool viewDefinition) =>
        ResolveModules(conn, name, schema, viewDefinition).Select(m => m.ObjectId).ToList();

    /// <summary>A procedure, function or trigger, with its sys.objects type: P, FN, IF, TF or TR.</summary>
    /// <param name="Recompiled">Created WITH RECOMPILE: compiled at every run, so the plan cache never holds it.</param>
    /// <param name="NativelyCompiled">
    /// Natively compiled: the plan cache counts its runs only while sys.sp_xtp_control_proc_exec_stats has turned
    /// execution statistics collection on.
    /// </param>
    /// <param name="Inlineable">
    /// A scalar function SQL Server can inline into the queries that call it (from SQL Server 2019): inlined, it has no
    /// plan or figures of its own.
    /// </param>
    private sealed record ModuleRef(
        int ObjectId, string Type, string Schema, string Name, bool Recompiled, bool NativelyCompiled = false, bool Inlineable = false);

    /// <summary>The procedures, functions and triggers called <paramref name="name"/>, with their types.</summary>
    /// <param name="majorVersion">
    /// The server's major version, from which sys.sql_modules tells an inlineable scalar function: its is_inlineable and
    /// inline_type came with SQL Server 2019. 0 leaves inlining unread.
    /// </param>
    private List<ModuleRef> ResolveModules(SqlConnection conn, string name, string? schema, bool viewDefinition, int majorVersion = 0)
    {
        var inlineable = majorVersion >= 15
            ? "CAST(CASE WHEN o.type = 'FN' AND m.is_inlineable = 1 AND m.inline_type = 1 THEN 1 ELSE 0 END AS bit)"
            : "CAST(0 AS bit)";
        using var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT o.object_id, o.type, s.name, o.name, CAST(ISNULL(m.is_recompiled, 0) AS bit),
                   CAST(ISNULL(m.uses_native_compilation, 0) AS bit), {inlineable}
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            LEFT JOIN sys.sql_modules m ON m.object_id = o.object_id
            WHERE o.name = @name
              AND (@schema IS NULL OR s.name = @schema)
              AND o.type IN ('P', 'FN', 'IF', 'TF', 'TR');
            """);
        cmd.Parameters.AddWithValue("@name", name);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);

        var modules = new List<ModuleRef>();
        using (var reader = cmd.ExecuteReader())
            while (reader.Read())
                modules.Add(new ModuleRef(reader.GetInt32(0), reader.GetString(1).Trim(), reader.GetString(2), reader.GetString(3),
                    reader.GetBoolean(4), reader.GetBoolean(5), reader.GetBoolean(6)));

        if (modules.Count > 0) return modules;

        var where = schema is null ? "" : $" in schema '{schema}'";
        throw new ToolInputException(
            $"No procedure, function or trigger named '{name}'{where} is visible to this login.",
            (viewDefinition
                ? ""
                : "Without VIEW DEFINITION on the database, SQL Server hides, without an error, every module the login "
                  + "holds no permission on. " + CheckPermissionsHint + " ")
            + "list_procedures and list_functions list the modules the login can see; leave 'object_name' empty to "
            + "search the query text instead.",
            null);
    }

    #endregion

    #region get_query_store_history

    public string GetQueryStoreHistory(long queryId, int days, string granularity)
    {
        CheckRange(days, 1, 3650, "days", 7);
        var bucket = granularity.ToLowerInvariant() switch
        {
            "day" => "CONVERT(date, SWITCHOFFSET(i.start_time, @offset))",
            "hour" => "DATEADD(HOUR, DATEDIFF(HOUR, CAST('2000-01-01' AS datetime2(0)), "
                      + "CONVERT(datetime2(0), SWITCHOFFSET(i.start_time, @offset))), CAST('2000-01-01' AS datetime2(0)))",
            "interval" => "CONVERT(datetime2(0), SWITCHOFFSET(i.start_time, @offset))",
            _ => throw new ToolInputException(
                $"'{granularity}' is not a granularity this tool knows.",
                "Use 'day', 'hour' or 'interval' (the Query Store's own interval).",
                new { granularity = "day" })
        };

        using var conn = OpenConnection();
        var store = OpenQueryStore(conn);
        var query = ReadQueryStoreQuery(conn, queryId);

        var queryIds = new List<long> { queryId };
        if (store.HasVariants)
        {
            using var cmd = CreateCommand(conn, """
                SELECT query_variant_query_id FROM sys.query_store_query_variant WHERE parent_query_id = @queryId;
                SELECT TOP (1) parent_query_id FROM sys.query_store_query_variant WHERE query_variant_query_id = @queryId;
                """);
            cmd.Parameters.AddWithValue("@queryId", queryId);
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) queryIds.Add(reader.GetInt64(0));
            if (reader.NextResult() && reader.Read())
                query["variant_of_query_id"] = reader.GetInt64(0);
            if (queryIds.Count > 1) query["variant_query_ids"] = queryIds.Skip(1).ToList();
        }
        var idList = string.Join(", ", queryIds);

        var (plans, planCount, executionsByPlan) = ReadHistoryPlans(conn, idList, days, store.MajorVersion);
        var (rows, truncated) = ReadHistoryRows(conn, idList, days, bucket, store.ServerOffset, granularity.ToLowerInvariant());
        var waits = ReadHistoryWaits(conn, idList, days, executionsByPlan);

        var notes = new List<string>(store.Notes) { RecompileNote, WindowNote };
        if (planCount > plans.Count)
            notes.Add($"The query has {planCount} plans; 'plans' shows the {plans.Count} that ran most in the window, "
                      + "while the rows and waits cover them all.");
        if (truncated)
            notes.Add($"Only the newest {MaxHistoryRows} rows fit, so the oldest buckets were left out: a shorter 'days' "
                      + "or a coarser granularity shows the whole window.");

        return JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["query_store"] = store.Header,
            ["window_days"] = days,
            ["query"] = query,
            ["plan_count"] = planCount,
            ["plans_shown"] = plans.Count,
            ["plans"] = plans,
            ["granularity"] = granularity.ToLowerInvariant(),
            ["times"] = $"Bucket starts are in the server's current UTC offset ({store.ServerOffset}); buckets from "
                        + "before a daylight saving change are not moved to the offset of their own day.",
            ["row_columns"] = HistoryRowColumns,
            ["row_count"] = rows.Count,
            ["rows_truncated"] = truncated,
            ["rows"] = rows,
            ["waits"] = waits,
            ["notes"] = notes
        });
    }

    /// <summary>The columns of a history row; executions counts every run, aborted and exceptions included.</summary>
    private static readonly string[] HistoryRowColumns =
    [
        "bucket_start", "plan_id", "executions", "aborted", "exceptions", "avg_duration_ms", "max_duration_ms",
        "avg_cpu_ms", "avg_logical_reads", "avg_physical_reads", "avg_dop", "max_dop", "avg_rows", "avg_memory_kb",
        "avg_tempdb_kb"
    ];

    private Dictionary<string, object?> ReadQueryStoreQuery(SqlConnection conn, long queryId)
    {
        using var cmd = CreateCommand(conn, $"""
            SELECT q.query_id,
                   OBJECT_SCHEMA_NAME(q.object_id),
                   OBJECT_NAME(q.object_id),
                   CONVERT(varchar(18), q.query_hash, 1),
                   q.query_parameterization_type_desc,
                   q.count_compiles,
                   q.last_compile_start_time,
                   q.last_execution_time,
                   q.avg_compile_duration / 1000.0,
                   LEFT(qt.query_sql_text, {HistoryTextLength}),
                   LEN(qt.query_sql_text),
                   CONVERT(bigint, cs.set_options),
                   cs.language_id,
                   cs.date_format,
                   cs.date_first,
                   q.object_id
            FROM sys.query_store_query q
            JOIN sys.query_store_query_text qt ON qt.query_text_id = q.query_text_id
            LEFT JOIN sys.query_context_settings cs ON cs.context_settings_id = q.context_settings_id
            WHERE q.query_id = @queryId;
            """);
        cmd.Parameters.AddWithValue("@queryId", queryId);
        using var reader = cmd.ExecuteReader();
        if (!reader.Read())
            throw new ToolInputException(
                $"The Query Store has no query with query_id {queryId}.",
                "find_query_store_queries and list_query_store_regressions give query ids. The Query Store also "
                + "removes queries it considers stale, or to save space.",
                null);

        Dictionary<string, object?>? settings = null;
        if (!reader.IsDBNull(11))
        {
            var bits = reader.GetInt64(11);
            var on = SetOptionBits.Where(o => (bits & o.Bit) != 0).Select(o => o.Name).ToList();
            settings = new Dictionary<string, object?>
            {
                ["set_options"] = bits,
                ["on"] = on,
                ["usual_options_off"] = UsualSetOptions.Where(o => !on.Contains(o)).ToList(),
                ["language_id"] = reader.IsDBNull(12) ? null : reader.GetValue(12),
                ["date_format"] = reader.IsDBNull(13) ? null : reader.GetValue(13),
                ["date_first"] = reader.IsDBNull(14) ? null : reader.GetValue(14)
            };
        }

        return new Dictionary<string, object?>
        {
            ["query_id"] = reader.GetInt64(0),
            ["object"] = QualifiedName(reader, 1, 2),
            ["object_id"] = ModuleId(reader, 15),
            ["query_hash"] = reader.IsDBNull(3) ? null : reader.GetString(3),
            ["parameterization"] = reader.IsDBNull(4) ? null : reader.GetString(4),
            ["count_compiles"] = reader.IsDBNull(5) ? null : reader.GetValue(5),
            ["last_compile_start_time"] = reader.IsDBNull(6) ? null : reader.GetValue(6),
            ["last_execution_time"] = reader.IsDBNull(7) ? null : reader.GetValue(7),
            ["avg_compile_duration_ms"] = reader.IsDBNull(8) ? null : Round2(reader.GetDouble(8)),
            ["query_text"] = reader.IsDBNull(9) ? null : reader.GetString(9),
            ["query_text_length"] = reader.IsDBNull(10) ? null : reader.GetValue(10),
            ["context_settings"] = settings
        };
    }

    /// <summary>
    /// The query's plans, the most executed in the window first and at most <see cref="MaxHistoryPlans"/> of them,
    /// with the count of all of them and the executions of each, which the waits divide by.
    /// </summary>
    private (List<Dictionary<string, object?>> Plans, int Count, Dictionary<long, long> Executions) ReadHistoryPlans(
        SqlConnection conn, string idList, int days, int majorVersion)
    {
        var planType = majorVersion >= 16 ? "p.plan_type_desc" : "CAST(NULL AS nvarchar(60))";
        using var cmd = CreateCommand(conn, $"""
            DECLARE @windowStart datetimeoffset = DATEADD(DAY, -@days, SYSDATETIMEOFFSET());
            SELECT p.plan_id,
                   p.query_id,
                   CONVERT(varchar(18), p.query_plan_hash, 1),
                   p.is_forced_plan,
                   p.plan_forcing_type_desc,
                   p.force_failure_count,
                   p.last_force_failure_reason_desc,
                   p.is_parallel_plan,
                   p.is_trivial_plan,
                   p.compatibility_level,
                   p.engine_version,
                   p.count_compiles,
                   p.initial_compile_start_time,
                   p.last_compile_start_time,
                   p.last_execution_time,
                   p.avg_compile_duration / 1000.0,
                   {planType},
                   w.executions,
                   w.avg_duration_ms,
                   w.max_duration_ms
            FROM sys.query_store_plan p
            OUTER APPLY (
                SELECT SUM(rs.count_executions) AS executions,
                       SUM(rs.avg_duration * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0) / 1000.0 AS avg_duration_ms,
                       CAST(MAX(rs.max_duration) AS float) / 1000.0 AS max_duration_ms
                FROM sys.query_store_runtime_stats rs
                JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = rs.runtime_stats_interval_id
                WHERE rs.plan_id = p.plan_id AND i.end_time > @windowStart
            ) w
            WHERE p.query_id IN ({idList})
            ORDER BY ISNULL(w.executions, 0) DESC, p.last_execution_time DESC, p.plan_id;
            """);
        cmd.Parameters.AddWithValue("@days", days);

        var plans = new List<Dictionary<string, object?>>();
        var executions = new Dictionary<long, long>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var planId = reader.GetInt64(0);
            var planExecutions = reader.IsDBNull(17) ? 0L : Convert.ToInt64(reader.GetValue(17), CultureInfo.InvariantCulture);
            executions[planId] = planExecutions;
            plans.Add(new Dictionary<string, object?>
            {
                ["plan_id"] = planId,
                ["query_id"] = reader.GetInt64(1),
                ["query_plan_hash"] = reader.IsDBNull(2) ? null : reader.GetString(2),
                ["is_forced_plan"] = reader.GetBoolean(3),
                ["plan_forcing_type"] = reader.IsDBNull(4) ? null : reader.GetString(4),
                ["force_failure_count"] = reader.IsDBNull(5) ? null : reader.GetValue(5),
                ["last_force_failure_reason"] = reader.IsDBNull(6) ? null : reader.GetString(6),
                ["is_parallel_plan"] = reader.GetBoolean(7),
                ["is_trivial_plan"] = reader.GetBoolean(8),
                ["compatibility_level"] = reader.IsDBNull(9) ? null : reader.GetValue(9),
                ["engine_version"] = reader.IsDBNull(10) ? null : reader.GetString(10),
                ["count_compiles"] = reader.IsDBNull(11) ? null : reader.GetValue(11),
                ["initial_compile_start_time"] = reader.IsDBNull(12) ? null : reader.GetValue(12),
                ["last_compile_start_time"] = reader.IsDBNull(13) ? null : reader.GetValue(13),
                ["last_execution_time"] = reader.IsDBNull(14) ? null : reader.GetValue(14),
                ["avg_compile_duration_ms"] = reader.IsDBNull(15) ? null : Round2(reader.GetDouble(15)),
                ["plan_type"] = reader.IsDBNull(16) ? null : reader.GetString(16),
                ["executions_in_window"] = planExecutions,
                ["avg_duration_ms_in_window"] = reader.IsDBNull(18) ? null : Round2(reader.GetDouble(18)),
                ["max_duration_ms_in_window"] = reader.IsDBNull(19) ? null : Round2(reader.GetDouble(19))
            });
        }

        var count = plans.Count;
        if (plans.Count > MaxHistoryPlans) plans.RemoveRange(MaxHistoryPlans, plans.Count - MaxHistoryPlans);
        return (plans, count, executions);
    }

    /// <summary>
    /// One row per bucket and plan, oldest first. When there are more than <see cref="MaxHistoryRows"/>, the newest
    /// are the ones kept: a regression being looked into is recent.
    /// </summary>
    private (List<object?[]> Rows, bool Truncated) ReadHistoryRows(
        SqlConnection conn, string idList, int days, string bucket, string offset, string granularity)
    {
        using var cmd = CreateCommand(conn, $"""
            DECLARE @windowStart datetimeoffset = DATEADD(DAY, -@days, SYSDATETIMEOFFSET());
            SELECT TOP (@limit)
                   b.bucket_start,
                   rs.plan_id,
                   SUM(rs.count_executions),
                   SUM(CASE WHEN rs.execution_type = 3 THEN rs.count_executions ELSE 0 END),
                   SUM(CASE WHEN rs.execution_type = 4 THEN rs.count_executions ELSE 0 END),
                   SUM(rs.avg_duration * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0) / 1000.0,
                   CAST(MAX(rs.max_duration) AS float) / 1000.0,
                   SUM(rs.avg_cpu_time * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0) / 1000.0,
                   SUM(rs.avg_logical_io_reads * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0),
                   SUM(rs.avg_physical_io_reads * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0),
                   SUM(rs.avg_dop * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0),
                   MAX(rs.max_dop),
                   SUM(rs.avg_rowcount * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0),
                   SUM(rs.avg_query_max_used_memory * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0) * 8,
                   SUM(rs.avg_tempdb_space_used * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0) * 8
            FROM sys.query_store_runtime_stats rs
            JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = rs.runtime_stats_interval_id
            JOIN sys.query_store_plan p ON p.plan_id = rs.plan_id
            CROSS APPLY (SELECT {bucket} AS bucket_start) b
            WHERE p.query_id IN ({idList}) AND i.end_time > @windowStart
            GROUP BY b.bucket_start, rs.plan_id
            ORDER BY b.bucket_start DESC, rs.plan_id DESC;
            """);
        cmd.Parameters.AddWithValue("@days", days);
        cmd.Parameters.AddWithValue("@limit", MaxHistoryRows + 1);
        cmd.Parameters.Add(new SqlParameter("@offset", System.Data.SqlDbType.NVarChar, 10) { Value = offset });

        var rows = new List<object?[]>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                var start = reader.GetValue(0) is DateTime dt
                    ? dt.ToString(granularity == "day" ? "yyyy-MM-dd" : "yyyy-MM-dd'T'HH:mm", CultureInfo.InvariantCulture)
                    : Convert.ToString(reader.GetValue(0), CultureInfo.InvariantCulture);
                var row = new object?[HistoryRowColumns.Length];
                row[0] = start;
                row[1] = reader.GetInt64(1);
                for (var i = 2; i < HistoryRowColumns.Length; i++)
                    row[i] = reader.IsDBNull(i) ? null : RoundEstimate(reader.GetValue(i));
                rows.Add(row);
            }
        }

        var truncated = rows.Count > MaxHistoryRows;
        if (truncated) rows.RemoveRange(MaxHistoryRows, rows.Count - MaxHistoryRows);
        rows.Reverse();
        return (rows, truncated);
    }

    private List<Dictionary<string, object?>> ReadHistoryWaits(
        SqlConnection conn, string idList, int days, Dictionary<long, long> executions)
    {
        using var cmd = CreateCommand(conn, $"""
            DECLARE @windowStart datetimeoffset = DATEADD(DAY, -@days, SYSDATETIMEOFFSET());
            SELECT ws.plan_id, ws.wait_category_desc, SUM(ws.total_query_wait_time_ms) AS total_ms
            FROM sys.query_store_wait_stats ws
            JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = ws.runtime_stats_interval_id
            JOIN sys.query_store_plan p ON p.plan_id = ws.plan_id
            WHERE p.query_id IN ({idList}) AND i.end_time > @windowStart
            GROUP BY ws.plan_id, ws.wait_category_desc
            HAVING SUM(ws.total_query_wait_time_ms) > 0
            ORDER BY ws.plan_id, total_ms DESC;
            """);
        cmd.Parameters.AddWithValue("@days", days);

        var byPlan = new Dictionary<long, List<Dictionary<string, object?>>>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                var planId = reader.GetInt64(0);
                var total = Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture);
                if (!byPlan.TryGetValue(planId, out var categories)) byPlan[planId] = categories = [];
                categories.Add(new Dictionary<string, object?>
                {
                    ["category"] = reader.GetString(1),
                    ["total_ms"] = Math.Round(total, 2),
                    ["ms_per_execution"] = executions.TryGetValue(planId, out var n) && n > 0 ? Math.Round(total / n, 2) : null
                });
            }
        }

        return byPlan.Select(kv => new Dictionary<string, object?> { ["plan_id"] = kv.Key, ["categories"] = kv.Value }).ToList();
    }

    #endregion

    #region list_query_store_regressions

    public string ListQueryStoreRegressions(
        int recentHours, int historyDays, string metric, int minExecutions, string orderBy, int top)
    {
        CheckRange(recentHours, 1, 24 * 90, "recent_hours", 24);
        CheckRange(historyDays, 1, 3650, "history_days", 7);
        CheckRange(minExecutions, 1, int.MaxValue, "min_executions", 2);
        CheckRange(top, 1, MaxListedQueries, "top", 20);

        if (!RegressionMetrics.TryGetValue(metric, out var m))
            throw new ToolInputException(
                $"'{metric}' is not a metric this tool compares.",
                "Use 'duration', 'cpu', 'logical_reads' or 'physical_reads'.",
                new { metric = "duration" });

        // Each ordering keeps only the queries it is about: heavier than before, unstable, or with more than one plan.
        var (filter, order) = orderBy.ToLowerInvariant() switch
        {
            "regression" => ("AND history_n >= @minExecutions AND recent_avg > history_avg",
                             "(recent_avg - history_avg) * recent_n DESC, query_id"),
            "variation" => ("AND variation IS NOT NULL", "variation DESC, recent_n DESC, query_id"),
            "plan_count" => ("AND plan_count >= 2", "plan_count DESC, recent_sum DESC, query_id"),
            _ => throw new ToolInputException(
                $"'{orderBy}' is not an ordering this tool knows.",
                "Use 'regression', 'variation' or 'plan_count'.",
                new { order_by = "regression" })
        };

        using var conn = OpenConnection();
        var store = OpenQueryStore(conn);

        // "Now" is read once, so that the ranking and the details that follow it split the intervals alike.
        DateTimeOffset recentStart;
        using (var cmd = CreateCommand(conn, "SELECT DATEADD(HOUR, -@recentHours, SYSDATETIMEOFFSET());"))
        {
            cmd.Parameters.AddWithValue("@recentHours", recentHours);
            recentStart = (DateTimeOffset)cmd.ExecuteScalar()!;
        }
        var historyStart = recentStart.AddDays(-historyDays);

        var ranked = new List<Dictionary<string, object?>>();
        using (var cmd = CreateCommand(conn, $"""
            WITH runs AS (
                SELECT {store.QueryOf("p")} AS query_id, rs.plan_id,
                       CASE WHEN i.end_time > @recentStart THEN 1 ELSE 0 END AS recent,
                       CAST(rs.count_executions AS float) AS n,
                       rs.{m.Average} AS m,
                       CAST(rs.{m.Maximum} AS float) AS mx,
                       rs.{m.Deviation} AS sd,
                       rs.execution_type
                FROM sys.query_store_runtime_stats rs
                JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = rs.runtime_stats_interval_id
                JOIN sys.query_store_plan p ON p.plan_id = rs.plan_id
                {store.VariantJoin("p")}
                WHERE i.end_time > @historyStart
            ),
            agg AS (
                SELECT query_id,
                       SUM(CASE WHEN recent = 1 THEN n ELSE 0 END) AS recent_n,
                       SUM(CASE WHEN recent = 1 THEN n * m ELSE 0 END) AS recent_sum,
                       MAX(CASE WHEN recent = 1 THEN mx END) AS recent_max,
                       SUM(CASE WHEN recent = 0 THEN n ELSE 0 END) AS history_n,
                       SUM(CASE WHEN recent = 0 THEN n * m ELSE 0 END) AS history_sum,
                       MAX(CASE WHEN recent = 0 THEN mx END) AS history_max,
                       SUM(CASE WHEN recent = 1 AND execution_type <> 0 THEN n ELSE 0 END) AS recent_failed,
                       COUNT(DISTINCT plan_id) AS plan_count,
                       SUM(n) AS all_n,
                       SUM(n * m) AS all_sum,
                       SUM(n * (sd * sd + m * m)) AS all_squares
                FROM runs
                GROUP BY query_id
            ),
            scored AS (
                SELECT *,
                       recent_sum / NULLIF(recent_n, 0) AS recent_avg,
                       history_sum / NULLIF(history_n, 0) AS history_avg,
                       SQRT(CASE WHEN all_squares / NULLIF(all_n, 0) - SQUARE(all_sum / NULLIF(all_n, 0)) > 0
                                 THEN all_squares / NULLIF(all_n, 0) - SQUARE(all_sum / NULLIF(all_n, 0))
                                 ELSE 0 END)
                           / NULLIF(all_sum / NULLIF(all_n, 0), 0) AS variation
                FROM agg
            )
            SELECT TOP (@limit)
                   query_id, recent_n, recent_avg, recent_max, history_n, history_avg, history_max, recent_failed,
                   plan_count, variation
            FROM scored
            WHERE recent_n >= @minExecutions
              {filter}
            ORDER BY {order};
            """))
        {
            cmd.Parameters.Add(new SqlParameter("@recentStart", System.Data.SqlDbType.DateTimeOffset) { Value = recentStart });
            cmd.Parameters.Add(new SqlParameter("@historyStart", System.Data.SqlDbType.DateTimeOffset) { Value = historyStart });
            cmd.Parameters.AddWithValue("@minExecutions", (double)minExecutions);
            cmd.Parameters.AddWithValue("@limit", top + 1);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                double? Value(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
                var recentAvg = Value(2) * m.Scale;
                var historyAvg = Value(5) * m.Scale;
                ranked.Add(new Dictionary<string, object?>
                {
                    ["query_id"] = reader.GetInt64(0),
                    ["recent_executions"] = (long)(Value(1) ?? 0),
                    ["recent_avg"] = Round2(recentAvg),
                    ["recent_max"] = Round2(Value(3) * m.Scale),
                    ["history_executions"] = (long)(Value(4) ?? 0),
                    ["history_avg"] = Round2(historyAvg),
                    ["history_max"] = Round2(Value(6) * m.Scale),
                    ["regression_ratio"] = recentAvg is not null && historyAvg is > 0 ? Round2(recentAvg / historyAvg) : null,
                    ["additional_total"] = recentAvg is not null && historyAvg is not null
                        ? Round2((recentAvg - historyAvg) * (Value(1) ?? 0))
                        : null,
                    ["recent_failed_executions"] = (long)(Value(7) ?? 0),
                    ["plan_count"] = reader.GetInt32(8),
                    ["variation"] = Round2(Value(9))
                });
            }
        }

        var truncated = ranked.Count > top;
        if (truncated) ranked.RemoveRange(top, ranked.Count - top);
        if (ranked.Count > 0) AddRegressionDetails(conn, store, ranked, recentStart, historyStart, m);

        return JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["query_store"] = store.Header,
            ["metric"] = metric.ToLowerInvariant(),
            ["unit"] = m.Unit,
            ["recent_window_hours"] = recentHours,
            ["history_window_days"] = historyDays,
            ["recent_window_start"] = FormatTime(recentStart),
            ["history_window_start"] = FormatTime(historyStart),
            ["order_by"] = orderBy.ToLowerInvariant(),
            ["query_count"] = ranked.Count,
            ["truncated"] = truncated,
            ["queries"] = ranked,
            ["notes"] = new List<string>(store.Notes) { WindowNote }
        });
    }

    /// <summary>
    /// The text, object and plans of each ranked query: which plans ran in each window, which one dominated,
    /// and which were compiled within the recent window.
    /// </summary>
    private void AddRegressionDetails(
        SqlConnection conn, QueryStoreState store, List<Dictionary<string, object?>> ranked,
        DateTimeOffset recentStart, DateTimeOffset historyStart, RegressionMetric m)
    {
        var idList = string.Join(", ", ranked.Select(r => (long)r["query_id"]!));

        var texts = new Dictionary<long, (string? Object, long? ObjectId, string? Text, object? Length)>();
        using (var cmd = CreateCommand(conn, $"""
            SELECT q.query_id, OBJECT_SCHEMA_NAME(q.object_id), OBJECT_NAME(q.object_id),
                   LEFT(qt.query_sql_text, {ListedTextLength}), LEN(qt.query_sql_text), q.object_id
            FROM sys.query_store_query q
            JOIN sys.query_store_query_text qt ON qt.query_text_id = q.query_text_id
            WHERE q.query_id IN ({idList});
            """))
        using (var reader = cmd.ExecuteReader())
            while (reader.Read())
                texts[reader.GetInt64(0)] = (QualifiedName(reader, 1, 2), ModuleId(reader, 5),
                                             reader.IsDBNull(3) ? null : reader.GetString(3),
                                             reader.IsDBNull(4) ? null : reader.GetValue(4));

        var plans = new List<(long Query, long Plan, bool Recent, long Executions, double? Avg, bool CompiledRecently)>();
        using (var cmd = CreateCommand(conn, $"""
            SELECT {store.QueryOf("p")}, rs.plan_id,
                   CASE WHEN i.end_time > @recentStart THEN 1 ELSE 0 END AS recent,
                   SUM(rs.count_executions),
                   SUM(rs.{m.Average} * rs.count_executions) / NULLIF(SUM(rs.count_executions), 0),
                   CASE WHEN MIN(p.initial_compile_start_time) >= @recentStart THEN 1 ELSE 0 END
            FROM sys.query_store_runtime_stats rs
            JOIN sys.query_store_runtime_stats_interval i ON i.runtime_stats_interval_id = rs.runtime_stats_interval_id
            JOIN sys.query_store_plan p ON p.plan_id = rs.plan_id
            {store.VariantJoin("p")}
            WHERE {store.QueryOf("p")} IN ({idList}) AND i.end_time > @historyStart
            GROUP BY {store.QueryOf("p")}, rs.plan_id, CASE WHEN i.end_time > @recentStart THEN 1 ELSE 0 END;
            """))
        {
            cmd.Parameters.Add(new SqlParameter("@recentStart", System.Data.SqlDbType.DateTimeOffset) { Value = recentStart });
            cmd.Parameters.Add(new SqlParameter("@historyStart", System.Data.SqlDbType.DateTimeOffset) { Value = historyStart });
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
                plans.Add((reader.GetInt64(0), reader.GetInt64(1), reader.GetInt32(2) == 1,
                           Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
                           reader.IsDBNull(4) ? null : reader.GetDouble(4) * m.Scale,
                           reader.GetInt32(5) == 1));
        }

        foreach (var row in ranked)
        {
            var id = (long)row["query_id"]!;
            if (texts.TryGetValue(id, out var t))
            {
                row["object"] = t.Object;
                row["object_id"] = t.ObjectId;
                row["query_text"] = t.Text;
                row["query_text_length"] = t.Length;
            }

            var mine = plans.Where(p => p.Query == id).ToList();
            object Window(bool recent) => mine.Where(p => p.Recent == recent)
                .OrderByDescending(p => p.Executions).ThenBy(p => p.Plan)
                .Select(p => new { plan_id = p.Plan, executions = p.Executions, avg = Round2(p.Avg) })
                .ToList();

            var recentTop = mine.Where(p => p.Recent).OrderByDescending(p => p.Executions).ThenBy(p => p.Plan).FirstOrDefault();
            var historyTop = mine.Where(p => !p.Recent).OrderByDescending(p => p.Executions).ThenBy(p => p.Plan).FirstOrDefault();

            row["recent_plans"] = Window(recent: true);
            row["history_plans"] = Window(recent: false);
            row["plan_changed"] = recentTop.Executions > 0 && historyTop.Executions > 0 && recentTop.Plan != historyTop.Plan;
            row["plans_compiled_in_recent_window"] = mine.Where(p => p.Recent && p.CompiledRecently)
                .Select(p => p.Plan).Distinct().ToList();
        }
    }

    #endregion

    #region get_query_plan_summary

    /// <summary>
    /// The summary of one plan: a Query Store plan by its plan_id, or a plan in the plan cache by its handle, whole or
    /// the one statement its offsets pick out. Exactly one of <paramref name="planId"/> and <paramref name="planHandle"/>
    /// is given.
    /// </summary>
    public string GetQueryPlanSummary(
        long planId, string? planHandle, int statementStartOffset, int statementEndOffset, int statement, int maxOperators)
    {
        CheckRange(maxOperators, 1, 200, "max_operators", 40);
        CheckStatementNumber(statement);
        if (planId < 0)
            throw new ToolInputException(
                $"'plan_id' is {planId}, and Query Store plan ids start at 1.",
                "Pass a plan_id from get_query_store_history or list_query_store_regressions, or a plan_handle instead.",
                new { plan_id = 1 });

        if ((planId > 0) == (planHandle is not null))
            throw new ToolInputException(
                planHandle is null
                    ? "Give either 'plan_id', a Query Store plan, or 'plan_handle', a plan in the plan cache."
                    : "Give 'plan_id' or 'plan_handle', not both.",
                "plan_id comes from get_query_store_history or list_query_store_regressions; plan_handle, with the offsets "
                + "of one statement, from find_cached_queries or get_active_requests.",
                new { plan_id = 1 });

        if (planHandle is not null)
        {
            var handle = ParsePlanHandle(planHandle);
            CheckStatementOffsets(statementStartOffset, statementEndOffset);
            return GetCachedPlanSummary(handle, statementStartOffset, statementEndOffset, statement, maxOperators);
        }

        if (statementStartOffset != 0 || statementEndOffset != -1)
            throw new ToolInputException(
                "'statement_start_offset' and 'statement_end_offset' pick a statement out of a plan in the plan cache, and "
                + "go with 'plan_handle'.",
                "A Query Store plan is the plan of one statement already; to pick one of several, pass its number as "
                + "'statement'.",
                new { plan_id = planId });

        using var conn = OpenConnection();
        var store = OpenQueryStore(conn);

        string? planXml;
        Dictionary<string, object?> source;
        using (var cmd = CreateCommand(conn, """
            SELECT p.query_plan, p.query_id, p.is_forced_plan, p.initial_compile_start_time, p.last_compile_start_time,
                   p.last_execution_time
            FROM sys.query_store_plan p
            WHERE p.plan_id = @planId;
            """))
        {
            cmd.Parameters.AddWithValue("@planId", planId);
            using var reader = cmd.ExecuteReader();
            if (!reader.Read())
                throw new ToolInputException(
                    $"The Query Store has no plan with plan_id {planId}.",
                    "get_query_store_history and list_query_store_regressions list the plans of a query.",
                    null);

            planXml = reader.IsDBNull(0) ? null : reader.GetString(0);
            source = new Dictionary<string, object?>
            {
                ["kind"] = "query_store",
                ["plan_id"] = planId,
                ["query_id"] = reader.GetInt64(1),
                ["is_forced_plan"] = reader.GetBoolean(2),
                ["initial_compile_start_time"] = reader.IsDBNull(3) ? null : reader.GetValue(3),
                ["last_compile_start_time"] = reader.IsDBNull(4) ? null : reader.GetValue(4),
                ["last_execution_time"] = reader.IsDBNull(5) ? null : reader.GetValue(5),
                ["note"] = "The compiled parameter values and the statistics below are those of the compilation that "
                           + "recorded this plan, which can be older than last_compile_start_time: a recompilation that "
                           + "produces the same plan does not replace them. The Query Store keeps the estimated plan, "
                           + "so nothing measured at run time (actual rows, spills, memory grant warnings) is in it."
            };
        }

        if (string.IsNullOrEmpty(planXml))
            throw new ToolInputException($"The Query Store holds no plan text for plan_id {planId}.", null, null);

        var summary = ShowplanSummary.Summarize([planXml], maxOperators, statement);
        var result = new Dictionary<string, object?>
        {
            ["source"] = source,
            ["plan_xml_length"] = planXml.Length
        };
        foreach (var (key, value) in summary) result[key] = value;
        if (store.Notes.Count > 0) result["notes"] = store.Notes;
        return JsonSerializer.Serialize(result);
    }

    #endregion

    /// <summary>A statement number, as statement_number gives it, or 0 for every statement.</summary>
    private static void CheckStatementNumber(int statement)
    {
        if (statement >= 0) return;
        throw new ToolInputException(
            $"'statement' is the number of one statement, from 1; {statement} was given.",
            "Omit it, or pass 0, for every statement.",
            new { statement = 0 });
    }

    private static void CheckRange(int value, int min, int max, string name, int usual)
    {
        if (value >= min && value <= max) return;
        throw new ToolInputException(
            $"'{name}' must be between {min} and {max}; {value} was given.",
            $"Omit it to take the default of {usual}.",
            new Dictionary<string, int> { [name] = usual });
    }

    private static string? QualifiedName(SqlDataReader reader, int schemaOrdinal, int nameOrdinal) =>
        reader.IsDBNull(nameOrdinal)
            ? null
            : reader.IsDBNull(schemaOrdinal)
                ? reader.GetString(nameOrdinal)
                : $"{reader.GetString(schemaOrdinal)}.{reader.GetString(nameOrdinal)}";

    /// <summary>The module that ran a query, which stays known when its name is hidden; null for a query outside any module.</summary>
    private static long? ModuleId(SqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) return null;
        var id = Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
        return id == 0 ? null : id;
    }

    private static string FormatTime(DateTimeOffset value) =>
        value.ToString("yyyy-MM-dd'T'HH:mm:sszzz", CultureInfo.InvariantCulture);

    private static double? Round2(double? value) => value is null ? null : Math.Round(value.Value, 2);
}
