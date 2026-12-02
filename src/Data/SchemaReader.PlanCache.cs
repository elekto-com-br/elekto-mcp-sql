// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// SQL Server's plan cache: the statements of a database whose plans SQL Server holds now, what their runs
/// cost since each plan was cached, and the plan of any of them.
/// </summary>
/// <remarks>
/// <para>
/// Before SQL Server 2022 the Query Store is off unless someone turned it on, and then the plan cache is the
/// only record left of what ran and with which plan. It keeps no history: a statement's figures count from
/// when its plan was cached (creation_time), and a plan evicted under memory pressure, recompiled, or lost to
/// a restart takes them along.
/// </para>
/// <para>
/// The cache is the server's, not a database's. A statement belongs to the database its batch was compiled
/// in, which is the 'dbid' attribute of its plan (sys.dm_exec_plan_attributes): for a procedure, function or
/// trigger the database that holds it; for an ad hoc or prepared batch the database the connection was in,
/// which sys.dm_exec_sql_text leaves NULL (measured on SQL Server 2019 and 2025). Reading that attribute for
/// every statement of a cache of 40,000 took 0.15 s on SQL Server 2025, and the whole list under a second
/// with a text_pattern. No plan is read for the list: each statement comes with its plan_handle and offsets,
/// which get_query_plan_summary takes. The batches the plan cache and activity tools send, and the permission
/// check every tool runs first, run in the same database and are cached under it; they start with
/// <see cref="DiagnosticMarker"/>, and the list leaves them out. Other tools' queries, the Query Store tools' or
/// check_permissions' among them, are listed as any other statement.
/// </para>
/// <para>
/// From SQL Server 2022 a statement whose best plan depends on its parameter values can run as variants (parameter
/// sensitive plan optimization; from SQL Server 2025 also optional parameter plan optimization). Each variant is
/// cached as a prepared statement of its own, with its own figures, while the module's plan keeps only the
/// dispatcher, which has none. sys.dm_exec_sql_text gives a variant no objectid; its text ends in
/// "option (PLAN PER VALUE(ObjectID = 1589580701, QueryVariantID = 1, ...))", where ObjectID is the module's, or 0
/// for an ad hoc statement, and that is the one link from the variant to its module (measured on SQL Server 2025).
/// A module whose statements only call procedures, or only declare, set and test variables, is cached with no
/// statement that has figures.
/// </para>
/// <para>
/// A plan is read by sys.dm_exec_text_query_plan, whose text escapes the 128 levels of nesting the xml type
/// allows, and which picks one statement out of the plan by its offsets. Measured on SQL Server 2019 and 2025:
/// a handle no longer in the cache returns no row, offsets that match no statement return the row with a NULL
/// plan, and a malformed handle fails with error 569.
/// </para>
/// <para>
/// The plan cache needs VIEW SERVER STATE (VIEW SERVER PERFORMANCE STATE from SQL Server 2022); without it
/// the DMVs fail with error 300, or 371 on SQL Server 2025, so the permission is checked first and the failure
/// names the GRANT, or the DENY that no GRANT lifts.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    private const int MaxPlanHandleBytes = 64;

    /// <summary>
    /// Starts every batch the plan cache and activity tools send, and the permission check every tool sends, so that
    /// find_cached_queries can leave them out. They run in the database they read, so their plans are cached under it,
    /// and a list ordered by 'newest' would otherwise start with the tool's own queries.
    /// </summary>
    internal const string DiagnosticMarker = "/* elekto-mcp-sql: diagnostics */";

    /// <summary>
    /// A command for a batch of this server's own diagnostics, which find_cached_queries leaves out. It always carries a
    /// parameter, so that SqlClient sends it through sp_executesql: in a database with PARAMETERIZATION FORCED, SQL Server
    /// caches each statement of a plain batch as a parameterized statement of its own, whose text drops the marker, but
    /// leaves a batch the client parameterized as it is (measured on SQL Server 2025). A SET inside it, such as
    /// <see cref="WithLockTimeout"/>'s, lasts for that batch alone.
    /// </summary>
    private SqlCommand CreateDiagnosticCommand(SqlConnection conn, string sql)
    {
        var cmd = CreateCommand(conn, DiagnosticMarker + "\n" + sql);
        cmd.Parameters.Add(new SqlParameter("@diagnostics", SqlDbType.Bit) { Value = true });
        return cmd;
    }

    /// <summary>The first column of each row a diagnostic batch returns, as text.</summary>
    private List<string> ReadDiagnosticStrings(SqlConnection conn, string sql)
    {
        using var cmd = CreateDiagnosticCommand(conn, sql);
        using var reader = cmd.ExecuteReader();
        var values = new List<string>();
        while (reader.Read())
            if (!reader.IsDBNull(0)) values.Add(reader.GetString(0));
        return values;
    }

    /// <summary>
    /// How long a read of names or of a plan waits for a lock. OBJECT_NAME, OBJECT_SCHEMA_NAME, the catalog views and
    /// sys.dm_exec_text_query_plan take schema stability locks, at every isolation level, which queue behind DDL: an ALTER
    /// left open in a transaction, or one that waits for its own lock behind an idle session (measured on SQL Server
    /// 2025). Without a limit they wait the whole command timeout, during the very incident get_active_requests is for.
    /// </summary>
    private const int MetadataLockTimeoutMs = 2000;

    /// <summary>Error 1222: the lock request time out period, <see cref="MetadataLockTimeoutMs"/>, was exceeded.</summary>
    private const int LockTimeoutError = 1222;

    /// <summary>
    /// <paramref name="sql"/>, run with <see cref="MetadataLockTimeoutMs"/> as its lock timeout: a lock held longer fails
    /// the statement with error 1222. Inside a diagnostic command the setting ends with the batch.
    /// </summary>
    private static string WithLockTimeout(string sql) =>
        string.Create(CultureInfo.InvariantCulture, $"SET LOCK_TIMEOUT {MetadataLockTimeoutMs};\n{sql}");

    private const string PlanCacheNote =
        "The plan cache holds the plans SQL Server keeps in memory now, and each statement's figures count from when "
        + "its plan was cached (creation_time): a plan evicted under memory pressure, recompiled, or lost to a restart "
        + "takes its figures with it. Where the Query Store is on, find_query_store_queries and get_query_store_history "
        + "keep the history across those.";

    private const string PlanCacheDatabaseNote =
        "A statement counts in the database it was compiled in: a procedure's, function's or trigger's in the one that "
        + "holds it, an ad hoc or prepared statement's in the one its connection was in. A query sent from another "
        + "database that names this one's tables is listed there, not here.";

    private const string LocalTimesNote =
        "creation_time and last_execution_time are in the server's local time; server_time gives its offset.";

    private const string NoSpillsNote =
        "This server's plan cache has no spill counts, which came with SQL Server 2017 CU3, so the spill fields are null.";

    /// <summary>
    /// The note for a section SQL Server refused after the server permission was checked: something check_permissions
    /// does not see refused it, so the answer carries no hint to call it.
    /// </summary>
    private const string RefusedSectionNote =
        "SQL Server refused a section although this login holds the server permission it needs, for a reason "
        + "check_permissions does not see, such as a DENY on a single view; 'unavailable' names it with SQL Server's error.";

    private const string HiddenModuleNameNote =
        "A module shown by its object_id alone is one SQL Server hides from this login: without VIEW DEFINITION on the "
        + "module's database, it names only the procedures, functions and triggers the login holds a permission on.";

    private const string VariantNote =
        "A statement with query_variant_id is a variant: for a statement whose best plan depends on its parameter values, "
        + "SQL Server can keep several plans and pick one at each run by those values (parameter sensitive plan "
        + "optimization, from SQL Server 2022; optional parameter plan optimization, from 2025). Each variant is cached "
        + "as a prepared statement of its own, with its own figures, and its text ends in PLAN PER VALUE(ObjectID = ..., "
        + "QueryVariantID = ...); object is the module it belongs to, whose own plan keeps only the dispatcher, which "
        + "counts nothing.";

    private const string DispatcherNote =
        "A statement of type MULTIPLE PLAN is a dispatcher: it has no plan of its own, and at each run SQL Server picks "
        + "one of its variants by the parameter values, within the boundaries parameter_sensitive_predicates gives. Each "
        + "variant is cached as a prepared statement of its own: find_cached_queries, with the module's object_name, "
        + "lists them with their plan_handle.";

    private const string CachedPlanNote =
        "A cached plan is the plan SQL Server compiled and reuses, kept as an estimated plan: nothing measured at run "
        + "time (actual rows, spills, memory grant warnings) is in it, and the compiled parameter values are those of "
        + "the compilation that cached it. use_count counts the runs that reused it since.";

    private static readonly Dictionary<string, (string Sql, string Description)> CachedQueryOrders =
        new(StringComparer.OrdinalIgnoreCase)
        {
            ["duration"] = ("s.total_elapsed_time DESC", "total duration since the plan was cached"),
            ["cpu"] = ("s.total_worker_time DESC", "total CPU since the plan was cached"),
            ["logical_reads"] = ("s.total_logical_reads DESC", "total logical reads since the plan was cached"),
            ["physical_reads"] = ("s.total_physical_reads DESC", "total physical reads since the plan was cached"),
            ["executions"] = ("s.execution_count DESC", "executions since the plan was cached"),
            ["avg_duration"] = ("s.total_elapsed_time / NULLIF(s.execution_count, 0) DESC", "average duration of an execution"),
            ["recompiles"] = ("s.plan_generation_num DESC", "plan_generation_num, how many times the plan was compiled"),
            ["newest"] = ("s.creation_time DESC", "the plans compiled most recently first")
        };

    /// <summary>Whether SQL Server lets the login read the server's state, and what refuses it.</summary>
    /// <param name="Granted">The login holds VIEW SERVER STATE, or from SQL Server 2022 VIEW SERVER PERFORMANCE STATE.</param>
    /// <param name="DeniedTo">
    /// The principals in the login's token, itself and its server roles, to which one of the permissions that give
    /// it is denied: VIEW SERVER PERFORMANCE STATE, VIEW SERVER STATE, which implies it, ALTER SERVER STATE, which
    /// implies that, or CONTROL SERVER.
    /// </param>
    /// <param name="Login">The login, which a server permission is granted to.</param>
    internal sealed record ServerStateAccess(bool Granted, IReadOnlyList<string> DeniedTo, string Login, int MajorVersion)
    {
        /// <summary>Refused by a DENY, which no GRANT lifts.</summary>
        public bool Denied => !Granted && DeniedTo.Count > 0;

        public string Permission => ServerStatePermission(MajorVersion);
    }

    /// <summary>
    /// Whether the login may read the server's state, and the DENY that refuses it, if one does. A DENY of VIEW SERVER
    /// STATE refuses VIEW SERVER PERFORMANCE STATE too, one of VIEW SERVER PERFORMANCE STATE refuses the DMVs to a
    /// login that holds VIEW SERVER STATE, and one of ALTER SERVER STATE, which covers VIEW SERVER STATE, refuses them
    /// as well (all measured on SQL Server 2025). A login sees in sys.server_permissions the rows of the principals in
    /// its own token, server roles included.
    /// </summary>
    internal ServerStateAccess ReadServerStateAccess(SqlConnection conn)
    {
        using var cmd = CreateDiagnosticCommand(conn, """
            SELECT CAST(ISNULL(COALESCE(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE'),
                                        HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE')), 0) AS bit),
                   SUSER_SNAME(),
                   CAST(SERVERPROPERTY('ProductMajorVersion') AS int);
            SELECT DISTINCT SUSER_NAME(sp.grantee_principal_id)
            FROM sys.server_permissions sp
            WHERE sp.class = 100
              AND sp.state = 'D'
              AND sp.permission_name IN ('VIEW SERVER PERFORMANCE STATE', 'VIEW SERVER STATE', 'ALTER SERVER STATE',
                                         'CONTROL SERVER')
              AND sp.grantee_principal_id IN (SELECT principal_id FROM sys.login_token)
            ORDER BY 1;
            """);
        using var reader = cmd.ExecuteReader();
        reader.Read();
        var granted = reader.GetBoolean(0);
        var login = reader.IsDBNull(1) ? "" : reader.GetString(1);
        var major = reader.IsDBNull(2) ? 0 : reader.GetInt32(2);

        var deniedTo = new List<string>();
        if (reader.NextResult())
            while (reader.Read())
                if (!reader.IsDBNull(0)) deniedTo.Add(reader.GetString(0));

        return new ServerStateAccess(granted, deniedTo, login, major);
    }

    /// <summary>
    /// The failure for a login SQL Server will not show its server state. A DENY, which no GRANT lifts, is told apart
    /// from a GRANT that is missing.
    /// </summary>
    /// <param name="what">What the call needed it for, as the start of a sentence: "Reading the plan cache".</param>
    /// <param name="without">What SQL Server does without it, when that needs saying, as a clause after a colon.</param>
    internal static ToolInputException MissingServerState(ServerStateAccess access, string what, string? without = null)
    {
        var tail = without is null ? "." : $": {without}.";
        if (access.DeniedTo.Count > 0)
            return new ToolInputException(
                $"{what} needs {access.Permission} on the server, and it is denied to "
                + $"{string.Join(", ", access.DeniedTo.Select(QuoteName))}{tail}",
                "No GRANT lifts a DENY: a server administrator has to revoke it. " + CheckPermissionsHint,
                null);

        var implied = access.MajorVersion >= 16 ? ", and VIEW SERVER STATE implies it" : "";
        return new ToolInputException(
            $"{what} needs {access.Permission} on the server, which this login lacks{tail}",
            $"USE master; GRANT {access.Permission} TO {QuoteName(access.Login)}; gives it{implied}. If a DENY of it applies "
            + "to the login, a GRANT does not lift it: the DENY has to be revoked. " + CheckPermissionsHint,
            null);
    }

    #region find_cached_queries

    public string FindCachedQueries(string? textPattern, string? objectName, string? schema, string orderBy, int top)
    {
        CheckRange(top, 1, MaxListedQueries, "top", 20);
        if (!CachedQueryOrders.TryGetValue(orderBy, out var order))
            throw new ToolInputException(
                $"'{orderBy}' is not an ordering this tool knows.",
                $"Use one of {string.Join(", ", CachedQueryOrders.Keys.Select(k => $"'{k}'"))}.",
                new { order_by = "duration" });
        if (textPattern is { Length: > MaxTextPatternLength })
            throw new ToolInputException(
                $"'text_pattern' is at most {MaxTextPatternLength} characters; {textPattern.Length} were given.",
                "A distinctive fragment of the statement, such as a table and a column name, is enough to find it.",
                new { text_pattern = "GenericSecurity" });
        if (schema is not null && objectName is null)
            throw new ToolInputException(
                "'schema' narrows 'object_name' and means nothing without it.",
                "Give object_name too, or leave schema empty. To find a statement by its text use text_pattern.",
                new { object_name = "LoadPrices", schema = "Feeder" });
        if (objectName is not null) ValidateIdentifier(objectName, "object_name");
        if (schema is not null) ValidateIdentifier(schema, nameof(schema));

        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);
        if (!probe.ReadServerState) throw MissingServerState(ReadServerStateAccess(conn), "Reading the plan cache");

        var modules = objectName is null
            ? null
            : ResolveModules(conn, objectName, schema, probe.ViewDefinition, probe.ProductMajorVersion);
        var withSpills = DmvsWithSpills(conn);
        var unavailable = new List<UnavailableSection>();

        var objectFilter = modules is null
            ? ""
            : $"AND COALESCE(st.objectid, pv.object_id) IN ({string.Join(", ", modules.Select(m => m.ObjectId))})";
        var spills = withSpills.Contains("dm_exec_query_stats")
            ? "s.total_spills, s.max_spills, s.last_spills"
            : "CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint)";

        // The statements are counted and ranked on their figures alone, and the text, which an IN list can make long, is
        // read again for the rows the TOP keeps: carried along, it would go through the spool that COUNT(*) OVER () needs.
        // The marker is compared in a binary collation, exact for it and far cheaper than the server's on every batch.
        // OPTION (RECOMPILE) is looked for as whole words, in a case-insensitive collation whatever the server's.
        string serverTime;
        int databaseId;
        var queries = new List<Dictionary<string, object?>>();
        var moduleIds = new List<int?>();
        var matched = 0;
        using (var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT CONVERT(varchar(40), SYSDATETIMEOFFSET(), 126), DB_ID();
            WITH here AS (
                SELECT qs.*
                FROM sys.dm_exec_query_stats qs
                CROSS APPLY (SELECT CONVERT(int, a.value) AS dbid
                             FROM sys.dm_exec_plan_attributes(qs.plan_handle) a
                             WHERE a.attribute = N'dbid') pa
                WHERE pa.dbid = DB_ID()
            ),
            statements AS (
                SELECT h.*, COALESCE(st.objectid, pv.object_id) AS objectid, pv.variant_id
                FROM here h
                CROSS APPLY sys.dm_exec_sql_text(h.sql_handle) st
                CROSS APPLY ({StatementTextSql("h", "st")}) t
                OUTER APPLY ({PlanPerValueSql("t.stmt")}) pv
                WHERE (@pattern IS NULL OR t.stmt LIKE @pattern)
                  AND (st.text IS NULL OR st.text COLLATE Latin1_General_BIN2 NOT LIKE @self)
                  {objectFilter}
            ),
            listed AS (
                SELECT TOP (@top) COUNT(*) OVER () AS matched, s.*
                FROM statements s
                ORDER BY {order.Sql}, s.last_execution_time DESC, s.plan_handle, s.statement_start_offset
            )
            SELECT s.matched, s.objectid,
                   LEFT(t.stmt, {ListedTextLength}), LEN(t.stmt),
                   CONVERT(varchar(130), s.plan_handle, 1), s.statement_start_offset, s.statement_end_offset,
                   CONVERT(varchar(18), s.query_hash, 1), CONVERT(varchar(18), s.query_plan_hash, 1),
                   s.creation_time, DATEDIFF(MINUTE, s.creation_time, GETDATE()), s.last_execution_time, s.plan_generation_num,
                   s.execution_count,
                   s.total_elapsed_time, s.max_elapsed_time, s.last_elapsed_time,
                   s.total_worker_time, s.max_worker_time, s.last_worker_time,
                   s.total_logical_reads, s.max_logical_reads, s.last_logical_reads,
                   s.total_physical_reads,
                   s.total_rows, s.last_rows,
                   s.min_dop, s.max_dop, s.last_dop,
                   s.total_grant_kb, s.max_grant_kb, s.last_grant_kb, s.max_used_grant_kb,
                   {spills},
                   CAST(CASE WHEN t.stmt COLLATE Latin1_General_100_CI_AS
                                  LIKE N'%[^a-z0-9_]OPTION%[^a-z0-9_]RECOMPILE[^a-z0-9_]%' THEN 1 ELSE 0 END AS bit),
                   s.variant_id
            FROM listed s
            OUTER APPLY sys.dm_exec_sql_text(s.sql_handle) st
            OUTER APPLY ({StatementTextSql("s", "st")}) t
            ORDER BY {order.Sql}, s.last_execution_time DESC, s.plan_handle, s.statement_start_offset;
            """))
        {
            cmd.Parameters.Add(new SqlParameter("@top", SqlDbType.Int) { Value = top });
            cmd.Parameters.Add(new SqlParameter("@pattern", SqlDbType.NVarChar, 4000) { Value = ContainsPattern(textPattern) });
            cmd.Parameters.Add(new SqlParameter("@self", SqlDbType.NVarChar, 4000) { Value = ContainsPattern(DiagnosticMarker) });

            using var reader = cmd.ExecuteReader();
            reader.Read();
            serverTime = reader.GetString(0);
            databaseId = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
            reader.NextResult();
            while (reader.Read())
            {
                matched = reader.GetInt32(0);
                long Long(int i) => reader.IsDBNull(i) ? 0 : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
                long? Nullable(int i) => reader.IsDBNull(i) ? null : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
                var executions = Long(13);
                double? Average(long total, double scale = 1) => executions > 0 ? Math.Round(total * scale / executions, 2) : null;
                const double Ms = 0.001;

                moduleIds.Add(reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
                var query = new Dictionary<string, object?>
                {
                    // Named below, in a step of its own.
                    ["object"] = null,
                    ["object_id"] = ModuleId(reader, 1),
                    ["statement_text"] = reader.IsDBNull(2) ? null : reader.GetString(2),
                    ["statement_text_length"] = reader.IsDBNull(3) ? null : reader.GetValue(3),
                    ["plan_handle"] = reader.GetString(4),
                    ["statement_start_offset"] = reader.GetInt32(5),
                    ["statement_end_offset"] = reader.GetInt32(6),
                    ["query_hash"] = reader.IsDBNull(7) ? null : reader.GetString(7),
                    ["query_plan_hash"] = reader.IsDBNull(8) ? null : reader.GetString(8),
                    ["creation_time"] = reader.IsDBNull(9) ? null : reader.GetValue(9),
                    ["plan_age_minutes"] = reader.IsDBNull(10) ? null : reader.GetValue(10),
                    ["last_execution_time"] = reader.IsDBNull(11) ? null : reader.GetValue(11),
                    ["plan_generation_num"] = Nullable(12),
                    ["executions"] = executions,
                    ["total_duration_ms"] = Math.Round(Long(14) * Ms, 2),
                    ["avg_duration_ms"] = Average(Long(14), Ms),
                    ["max_duration_ms"] = Math.Round(Long(15) * Ms, 2),
                    ["last_duration_ms"] = Math.Round(Long(16) * Ms, 2),
                    ["total_cpu_ms"] = Math.Round(Long(17) * Ms, 2),
                    ["avg_cpu_ms"] = Average(Long(17), Ms),
                    ["max_cpu_ms"] = Math.Round(Long(18) * Ms, 2),
                    ["last_cpu_ms"] = Math.Round(Long(19) * Ms, 2),
                    ["total_logical_reads"] = Long(20),
                    ["avg_logical_reads"] = Average(Long(20)),
                    ["max_logical_reads"] = Long(21),
                    ["last_logical_reads"] = Long(22),
                    ["total_physical_reads"] = Long(23),
                    ["avg_physical_reads"] = Average(Long(23)),
                    ["avg_rows"] = Average(Long(24)),
                    ["last_rows"] = Nullable(25),
                    ["min_dop"] = Nullable(26),
                    ["max_dop"] = Nullable(27),
                    ["last_dop"] = Nullable(28),
                    ["avg_grant_kb"] = Average(Long(29)),
                    ["max_grant_kb"] = Nullable(30),
                    ["last_grant_kb"] = Nullable(31),
                    ["max_used_grant_kb"] = Nullable(32),
                    ["total_spill_pages"] = Nullable(33),
                    ["max_spill_pages"] = Nullable(34),
                    ["last_spill_pages"] = Nullable(35)
                };
                if (reader.GetBoolean(36)) query["option_recompile"] = true;
                if (!reader.IsDBNull(37)) query["query_variant_id"] = reader.GetInt32(37);
                queries.Add(query);
            }
        }

        // The modules asked for are named already; the others are read in a step of their own, so that a module being
        // altered in an open transaction costs its name rather than the list.
        var names = modules?.ToDictionary(m => m.ObjectId, m => (string?)$"{m.Schema}.{m.Name}");
        var listedModules = moduleIds.OfType<int>().Distinct().ToList();
        if (names is null && listedModules.Count > 0)
            names = TrySection(conn, "object_names", unavailable,
                    () => ReadObjectNames(conn, listedModules.Select(id => (databaseId, id)).ToList()))
                ?.ToDictionary(kv => kv.Key.ObjectId, kv => kv.Value);
        if (names is not null)
            for (var i = 0; i < queries.Count; i++)
                if (moduleIds[i] is { } id && names.TryGetValue(id, out var name))
                    queries[i]["object"] = name;

        var result = new Dictionary<string, object?>
        {
            ["server_time"] = serverTime,
            ["order_by"] = orderBy.ToLowerInvariant(),
            ["order"] = order.Description,
            ["matched_count"] = matched,
            ["query_count"] = queries.Count,
            ["truncated"] = matched > queries.Count,
            ["queries"] = queries
        };

        var notes = new List<string> { PlanCacheNote, PlanCacheDatabaseNote, LocalTimesNote };
        if (queries.Any(q => q.ContainsKey("option_recompile")))
            notes.Add("A statement with option_recompile is compiled at every run (OPTION (RECOMPILE)): the plan cache keeps "
                      + "the figures of its last run alone, so executions is 1, and plan_generation_num counts its compilations.");
        if (queries.Any(q => q.ContainsKey("query_variant_id"))) notes.Add(VariantNote);
        if (!withSpills.Contains("dm_exec_query_stats")) notes.Add(NoSpillsNote);
        if (!probe.ViewDefinition) notes.Add(HiddenModulesNote);

        if (modules is not null)
        {
            var moduleStats = TrySection(conn, "module_stats", unavailable, () => ReadModuleStats(conn, modules, withSpills));
            result["module_stats"] = moduleStats;
            if (modules.Any(m => m.Type == "IF"))
                notes.Add("An inline table-valued function has no statements of its own in the plan cache: SQL Server expands "
                          + "it into each query that calls it, and those count where they run.");
            static List<string> Named(IEnumerable<ModuleRef> found) => found.Select(m => $"{m.Schema}.{m.Name}").ToList();
            var recompiled = Named(modules.Where(m => m.Recompiled));
            if (recompiled.Count > 0)
                notes.Add($"{string.Join(", ", recompiled)} {(recompiled.Count == 1 ? "is" : "are")} created WITH RECOMPILE: "
                          + "SQL Server compiles it at every run and caches no plan for it, so the plan cache never holds its "
                          + "statements. The Query Store records them where it is on: find_query_store_queries finds them.");
            var inlineable = Named(modules.Where(m => m.Inlineable));
            if (inlineable.Count > 0)
                notes.Add($"{string.Join(", ", inlineable)} {(inlineable.Count == 1 ? "is a scalar function" : "are scalar functions")} "
                          + $"SQL Server can inline into the queries that call {(inlineable.Count == 1 ? "it" : "them")} (scalar UDF "
                          + "inlining, from SQL Server 2019 at compatibility level 150): inlined, a function has no plan, statements "
                          + "or totals of its own, and its work counts in the statements of those queries.");
            var tableValued = Named(modules.Where(m => m.Type == "TF"));
            if (tableValued.Count > 0)
                notes.Add($"{string.Join(", ", tableValued)} "
                          + $"{(tableValued.Count == 1 ? "is a multi-statement table-valued function" : "are multi-statement table-valued functions")}, "
                          + "for which SQL Server keeps no totals of its own (sys.dm_exec_function_stats leaves such functions "
                          + "out), so module_stats has no row for one; its statements, while their plans are cached, are listed "
                          + "with their figures.");
            var native = Named(modules.Where(m => m.NativelyCompiled));
            if (native.Count > 0)
                notes.Add($"{string.Join(", ", native)} {(native.Count == 1 ? "is" : "are")} natively compiled: SQL Server counts "
                          + "such a module's runs in the plan cache only while execution statistics collection is on, which it is not "
                          + "by default (sys.sp_xtp_control_proc_exec_stats and sys.sp_xtp_control_query_exec_stats turn it on).");
            // With no statement listed, and none left out by text_pattern, the module's own figures tell whether its plan is
            // cached at all: SQL Server keeps none for a statement that calls a procedure or only handles variables. Unread,
            // they leave it unsaid. The modules the notes above explain keep no figures of the kind these notes read.
            if (matched == 0 && textPattern is null && moduleStats is not null)
            {
                var cached = moduleStats.Select(s => Convert.ToInt32(s["object_id"], CultureInfo.InvariantCulture)).ToHashSet();
                var expected = modules
                    .Where(m => !m.Recompiled && m.Type is not ("IF" or "TF") && !m.Inlineable && !m.NativelyCompiled)
                    .ToList();
                var bare = expected.Where(m => cached.Contains(m.ObjectId)).Select(m => $"{m.Schema}.{m.Name}").ToList();
                var absent = expected.Where(m => !cached.Contains(m.ObjectId)).Select(m => $"{m.Schema}.{m.Name}").ToList();
                if (bare.Count > 0)
                    notes.Add($"{string.Join(", ", bare)} {(bare.Count == 1 ? "has its plan" : "have their plans")} in the "
                              + "cache, as module_stats shows, but no statement with figures: SQL Server keeps none for a "
                              + "statement that only calls a procedure (EXEC), whose statements count under that procedure's "
                              + "own name, nor for one that only declares, sets or tests variables.");
                if (absent.Count > 0)
                    notes.Add($"Nothing of {string.Join(", ", absent)} is in the plan cache now: "
                              + $"{(absent.Count == 1 ? "it has" : "they have")} not run since the plan left the cache, or since "
                              + "SQL Server started.");
            }
        }

        result["notes"] = notes;
        if (unavailable.Count > 0)
        {
            // The server permission was checked before any section was read, so check_permissions cannot help.
            var visibility = Visibility(UnavailableNotes(unavailable, RefusedSectionNote), permissionsCanHelp: false);
            visibility["unavailable"] = unavailable;
            result["visibility"] = visibility;
        }

        return JsonSerializer.Serialize(result);
    }

    /// <summary>
    /// The schema-qualified names of modules, by database and object id, read on their own: OBJECT_NAME waits on the lock
    /// an ALTER holds on a module until its transaction ends, and here that costs the names after
    /// <see cref="MetadataLockTimeoutMs"/>, not the answer. A module SQL Server hides from the login, or dropped since,
    /// comes back with a null name.
    /// </summary>
    private Dictionary<(int DatabaseId, int ObjectId), string?> ReadObjectNames(
        SqlConnection conn, IReadOnlyCollection<(int DatabaseId, int ObjectId)> ids)
    {
        var rows = string.Join(", ", ids.Select(i => string.Create(CultureInfo.InvariantCulture, $"({i.DatabaseId}, {i.ObjectId})")));
        using var cmd = CreateDiagnosticCommand(conn, WithLockTimeout($"""
            SELECT v.database_id, v.object_id,
                   OBJECT_SCHEMA_NAME(v.object_id, v.database_id), OBJECT_NAME(v.object_id, v.database_id)
            FROM (VALUES {rows}) v (database_id, object_id);
            """));
        var names = new Dictionary<(int DatabaseId, int ObjectId), string?>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            names.TryAdd((reader.GetInt32(0), reader.GetInt32(1)), QualifiedName(reader, 2, 3));
        return names;
    }

    /// <summary>
    /// The text of one statement out of its batch, as a derived table with the column stmt. The offsets count bytes
    /// of Unicode text from 0, and -1 ends at the end of the batch.
    /// </summary>
    private static string StatementTextSql(string statsAlias, string textAlias) => $"""
        SELECT SUBSTRING({textAlias}.text, {statsAlias}.statement_start_offset / 2 + 1,
                         (CASE WHEN {statsAlias}.statement_end_offset = -1
                                    OR {statsAlias}.statement_end_offset < {statsAlias}.statement_start_offset
                               THEN DATALENGTH({textAlias}.text)
                               ELSE {statsAlias}.statement_end_offset END
                          - {statsAlias}.statement_start_offset) / 2 + 1) AS stmt
        """;

    /// <summary>
    /// The module and variant of a statement that is a variant (SQL Server 2022 and later), read from the hint that ends
    /// its text: "option (PLAN PER VALUE(ObjectID = 1589580701, QueryVariantID = 1, predicate_range(...)))". A derived
    /// table of object_id, null for a variant of an ad hoc statement, whose ObjectID is 0, and variant_id; no row for a
    /// statement that is no variant. Each length is a comma's position less a start that CHARINDEX found it from, so
    /// SUBSTRING never gets a negative one.
    /// </summary>
    /// <param name="text">The text, as an SQL expression: the statement's own, or a variant's batch, which holds it alone.</param>
    private static string PlanPerValueSql(string text) => $"""
        SELECT NULLIF(TRY_CONVERT(int, SUBSTRING({text}, p.o, NULLIF(CHARINDEX(N',', {text}, p.o), 0) - p.o)), 0) AS object_id,
               TRY_CONVERT(int, SUBSTRING({text}, v.o, NULLIF(CHARINDEX(N',', {text}, v.o), 0) - v.o)) AS variant_id
        FROM (SELECT NULLIF(CHARINDEX(N'PLAN PER VALUE(ObjectID = ', {text}), 0) + 26 AS o) p
        OUTER APPLY (SELECT NULLIF(CHARINDEX(N'QueryVariantID = ', {text}, p.o), 0) + 17 AS o) v
        WHERE p.o IS NOT NULL
        """;

    /// <summary>
    /// The stats DMVs, among those of the plan cache, that count spills: the columns came with SQL Server 2017 CU3,
    /// and sys.dm_exec_function_stats has none even on SQL Server 2025.
    /// </summary>
    private HashSet<string> DmvsWithSpills(SqlConnection conn) =>
        ReadDiagnosticStrings(conn, """
            SELECT OBJECT_NAME(c.object_id)
            FROM sys.all_columns c
            WHERE c.name = 'total_spills'
              AND c.object_id IN (OBJECT_ID('sys.dm_exec_query_stats'), OBJECT_ID('sys.dm_exec_procedure_stats'),
                                  OBJECT_ID('sys.dm_exec_function_stats'), OBJECT_ID('sys.dm_exec_trigger_stats'));
            """).ToHashSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The module's own figures, from the DMV of its kind: a procedure's, a scalar function's, a trigger's. An inline
    /// function has none, since it is expanded into the queries that call it, and sys.dm_exec_function_stats leaves out
    /// multi-statement table-valued functions and the scalar functions SQL Server inlines. A module has a row per plan
    /// cached for it, as one per set of SET options. The names are those <see cref="ResolveModules"/> read, so that no
    /// lock on a module's metadata holds the figures up.
    /// </summary>
    private List<Dictionary<string, object?>> ReadModuleStats(SqlConnection conn, List<ModuleRef> modules, HashSet<string> withSpills)
    {
        var names = modules.ToDictionary(m => m.ObjectId, m => $"{m.Schema}.{m.Name}");
        var branches = new List<string>();
        void Add(string kind, string dmv, string[] types)
        {
            var ids = modules.Where(m => types.Contains(m.Type)).Select(m => m.ObjectId).ToList();
            if (ids.Count == 0) return;
            var spills = withSpills.Contains(dmv) ? "m.total_spills" : "CAST(NULL AS bigint)";
            branches.Add($"""
                SELECT '{kind}', m.object_id,
                       m.cached_time, DATEDIFF(MINUTE, m.cached_time, GETDATE()), m.last_execution_time, m.execution_count,
                       m.total_elapsed_time, m.max_elapsed_time, m.last_elapsed_time,
                       m.total_worker_time, m.max_worker_time, m.last_worker_time,
                       m.total_logical_reads, m.max_logical_reads, m.last_logical_reads,
                       m.total_physical_reads, {spills},
                       CONVERT(varchar(130), m.plan_handle, 1)
                FROM sys.{dmv} m
                WHERE m.database_id = DB_ID() AND m.object_id IN ({string.Join(", ", ids)})
                """);
        }
        Add("procedure", "dm_exec_procedure_stats", ["P"]);
        Add("function", "dm_exec_function_stats", ["FN"]);
        Add("trigger", "dm_exec_trigger_stats", ["TR"]);

        var stats = new List<Dictionary<string, object?>>();
        if (branches.Count == 0) return stats;

        using var cmd = CreateDiagnosticCommand(conn, string.Join("\nUNION ALL\n", branches) + "\nORDER BY 7 DESC;");
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            long Long(int i) => reader.IsDBNull(i) ? 0 : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            var executions = Long(5);
            double? Average(long total, double scale = 1) => executions > 0 ? Math.Round(total * scale / executions, 2) : null;
            const double Ms = 0.001;
            var objectId = reader.GetInt32(1);
            stats.Add(new Dictionary<string, object?>
            {
                ["kind"] = reader.GetString(0),
                ["object"] = names.GetValueOrDefault(objectId),
                ["object_id"] = objectId,
                ["cached_time"] = reader.IsDBNull(2) ? null : reader.GetValue(2),
                ["plan_age_minutes"] = reader.IsDBNull(3) ? null : reader.GetValue(3),
                ["last_execution_time"] = reader.IsDBNull(4) ? null : reader.GetValue(4),
                ["executions"] = executions,
                ["total_duration_ms"] = Math.Round(Long(6) * Ms, 2),
                ["avg_duration_ms"] = Average(Long(6), Ms),
                ["max_duration_ms"] = Math.Round(Long(7) * Ms, 2),
                ["last_duration_ms"] = Math.Round(Long(8) * Ms, 2),
                ["total_cpu_ms"] = Math.Round(Long(9) * Ms, 2),
                ["avg_cpu_ms"] = Average(Long(9), Ms),
                ["max_cpu_ms"] = Math.Round(Long(10) * Ms, 2),
                ["last_cpu_ms"] = Math.Round(Long(11) * Ms, 2),
                ["total_logical_reads"] = Long(12),
                ["avg_logical_reads"] = Average(Long(12)),
                ["max_logical_reads"] = Long(13),
                ["last_logical_reads"] = Long(14),
                ["avg_physical_reads"] = Average(Long(15)),
                ["total_spill_pages"] = reader.IsDBNull(16) ? null : reader.GetInt64(16),
                ["plan_handle"] = reader.GetString(17)
            });
        }
        return stats;
    }

    /// <summary>
    /// As <see cref="TryDmvSection"/>, for a section read by code of its own: the section comes back null, and
    /// 'visibility.unavailable' says why, unless the error closed the connection.
    /// </summary>
    internal static T? TrySection<T>(SqlConnection conn, string section, List<UnavailableSection> unavailable, Func<T> read)
        where T : class
    {
        try
        {
            return read();
        }
        catch (SqlException ex) when (conn.State == ConnectionState.Open)
        {
            unavailable.Add(UnavailableSection.From(section, ex));
            return null;
        }
    }

    #endregion

    #region get_query_plan_summary, from the plan cache

    /// <summary>
    /// The bytes of a plan handle written as find_cached_queries and get_active_requests write it: 0x and two
    /// hexadecimal digits a byte. The 0x may be left out. It is checked here, and sent as a typed varbinary(64)
    /// parameter, never as text.
    /// </summary>
    internal static byte[] ParsePlanHandle(string text)
    {
        var digits = text.StartsWith("0x", StringComparison.OrdinalIgnoreCase) ? text[2..] : text;
        if (digits.Length > 0 && digits.Length % 2 == 0 && digits.Length <= MaxPlanHandleBytes * 2
            && digits.All(char.IsAsciiHexDigit))
            return Convert.FromHexString(digits);

        var shown = text.Length <= 140 ? text : text[..140] + "…";
        throw new ToolInputException(
            $"'plan_handle' must be a plan handle as find_cached_queries and get_active_requests write it: 0x and two "
            + $"hexadecimal digits a byte, at most {MaxPlanHandleBytes} bytes. '{shown}' is not one.",
            "Copy plan_handle from one of those answers, as it is.",
            new { plan_handle = "0x0600050074D4A10850A1DA6E2E02000001000000000000000000000000000000000000000000000000000000" });
    }

    /// <summary>
    /// The offsets of one statement in a batch, as the plan cache gives them: bytes of Unicode text from 0, so even.
    /// 0 and -1 are the whole batch, and every statement of its plan. -1 goes with 0 alone: sys.dm_exec_text_query_plan
    /// picks a statement by both of its offsets, and sys.dm_exec_query_stats and sys.dm_exec_requests give every
    /// statement, the last one too, the offset where it ends (measured on SQL Server 2019 and 2025), so a start with
    /// -1 picks nothing.
    /// </summary>
    internal static void CheckStatementOffsets(int start, int end)
    {
        if (start < 0 || start % 2 != 0)
            throw new ToolInputException(
                $"'statement_start_offset' is {start}, and a statement starts at 0 or at an even number of bytes into its batch.",
                "Pass statement_start_offset as find_cached_queries or get_active_requests return it, or leave it out "
                + "with statement_end_offset for every statement of the plan.",
                new { statement_start_offset = 0, statement_end_offset = -1 });
        if (end == -1 && start != 0)
            throw new ToolInputException(
                $"'statement_end_offset' is -1 with statement_start_offset {start}: -1 goes only with 0, for every statement "
                + "of the plan. SQL Server picks one statement by both of its offsets, and gives each, the last one too, the "
                + "offset where it ends.",
                "Pass statement_end_offset as find_cached_queries or get_active_requests return it with that "
                + "statement_start_offset, or leave both out for every statement of the plan.",
                new { statement_start_offset = 0, statement_end_offset = -1 });
        if (end != -1 && (end <= start || end % 2 != 0))
            throw new ToolInputException(
                $"'statement_end_offset' is {end}, and a statement ends at an even number of bytes past its start, "
                + $"{start}.",
                "Pass statement_end_offset as find_cached_queries or get_active_requests return it, or leave it out "
                + "with statement_start_offset for every statement of the plan.",
                new { statement_start_offset = 0, statement_end_offset = -1 });
    }

    /// <summary>
    /// The summary of a plan in the plan cache: all of it, or the one statement the offsets pick out of it. Reading a
    /// plan waits on the schema lock an ALTER holds on what the plan names, so it gives up after
    /// <see cref="MetadataLockTimeoutMs"/> and says so.
    /// </summary>
    private string GetCachedPlanSummary(byte[] handle, int start, int end, int statement, int maxOperators)
    {
        var whole = start == 0 && end == -1;
        var shown = "0x" + Convert.ToHexString(handle);

        using var conn = OpenConnection();
        var access = ReadServerStateAccess(conn);
        if (!access.Granted) throw MissingServerState(access, "Reading a plan from the plan cache");

        var found = false;
        string? planXml = null;
        Dictionary<string, object?> source;
        string? otherDatabase = null;
        using (var cmd = CreateDiagnosticCommand(conn, WithLockTimeout($"""
            SELECT tp.query_plan, DB_NAME(tp.dbid), CAST(CASE WHEN tp.dbid = DB_ID() THEN 1 ELSE 0 END AS bit),
                   m.objectid, OBJECT_SCHEMA_NAME(m.objectid, m.dbid), OBJECT_NAME(m.objectid, m.dbid),
                   cp.objtype, cp.usecounts, qs.creation_time, qs.last_execution_time
            FROM sys.dm_exec_text_query_plan(@handle, @start, @end) tp
            OUTER APPLY sys.dm_exec_sql_text(@handle) st
            OUTER APPLY ({PlanPerValueSql("st.text")}) pv
            CROSS APPLY (SELECT COALESCE(st.objectid, pv.object_id) AS objectid, COALESCE(st.dbid, tp.dbid) AS dbid) m
            OUTER APPLY (SELECT TOP (1) c.objtype, c.usecounts FROM sys.dm_exec_cached_plans c WHERE c.plan_handle = @handle) cp
            OUTER APPLY (SELECT MIN(q.creation_time) AS creation_time, MAX(q.last_execution_time) AS last_execution_time
                         FROM sys.dm_exec_query_stats q
                         WHERE q.plan_handle = @handle
                           AND (@whole = 1 OR (q.statement_start_offset = @start AND q.statement_end_offset = @end))) qs;
            """)))
        {
            cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.VarBinary, MaxPlanHandleBytes) { Value = handle });
            cmd.Parameters.Add(new SqlParameter("@start", SqlDbType.Int) { Value = start });
            cmd.Parameters.Add(new SqlParameter("@end", SqlDbType.Int) { Value = end });
            cmd.Parameters.Add(new SqlParameter("@whole", SqlDbType.Bit) { Value = whole });

            source = new Dictionary<string, object?> { ["kind"] = "plan_cache", ["plan_handle"] = shown };
            if (!whole)
            {
                source["statement_start_offset"] = start;
                source["statement_end_offset"] = end;
            }

            try
            {
                using var reader = cmd.ExecuteReader();
                if (reader.Read())
                {
                    found = true;
                    planXml = reader.IsDBNull(0) ? null : reader.GetString(0);
                    var database = reader.IsDBNull(1) ? null : reader.GetString(1);
                    if (!reader.IsDBNull(2) && !reader.GetBoolean(2)) otherDatabase = database;
                    source["database"] = database;
                    source["object"] = QualifiedName(reader, 4, 5);
                    source["object_id"] = ModuleId(reader, 3);
                    source["plan_type"] = reader.IsDBNull(6) ? null : reader.GetString(6);
                    source["use_count"] = reader.IsDBNull(7) ? null : reader.GetValue(7);
                    source["creation_time"] = reader.IsDBNull(8) ? null : reader.GetValue(8);
                    source["last_execution_time"] = reader.IsDBNull(9) ? null : reader.GetValue(9);
                    source["note"] = CachedPlanNote;
                }
            }
            catch (SqlException ex) when (ex.Number == 569)
            {
                throw new ToolInputException(
                    $"SQL Server says {shown} is not a valid plan handle (error 569): {ex.Message}",
                    "Copy plan_handle as find_cached_queries or get_active_requests return it.",
                    null);
            }
            catch (SqlException ex) when (ex.Number == LockTimeoutError)
            {
                throw new ToolInputException(
                    $"SQL Server could not read plan_handle {shown} within {MetadataLockTimeoutMs} ms: what the plan belongs to "
                    + "or names is locked, as by an ALTER left open in a transaction or waiting for its own lock "
                    + $"(error {LockTimeoutError}): {ex.Message}",
                    "Nothing in the call is wrong. Call again once the transaction that holds the lock ends; "
                    + "get_active_requests shows the requests that wait on it and the session that blocks them.",
                    null);
            }
        }

        if (!found)
            throw new ToolInputException(
                $"No plan with plan_handle {shown} is in the plan cache now.",
                "SQL Server evicts plans under memory pressure, and drops a plan when it recompiles, when a statistic it "
                + "used is updated, on DBCC FREEPROCCACHE and on a restart. Call find_cached_queries, or "
                + "get_active_requests, again for the handle of the plan in use now.",
                null);

        if (planXml is null)
            throw whole
                ? new ToolInputException(
                    $"The plan cache holds plan_handle {shown}, but SQL Server returned no plan text for it.",
                    "A stub, which SQL Server keeps in place of the plan of an ad hoc batch that ran once while 'optimize "
                    + "for ad hoc workloads' is on, has no plan; nor does a plan whose XML SQL Server cannot produce. Nothing "
                    + "in the call is wrong.",
                    null)
                : new ToolInputException(
                    $"The plan cache holds plan_handle {shown}, but no statement of it starts at offset {start} and ends at {end}.",
                    "Pass statement_start_offset and statement_end_offset exactly as find_cached_queries or get_active_requests "
                    + "return them with this plan_handle, or leave both out for every statement of the plan.",
                    null);

        var summary = ShowplanSummary.Summarize([planXml], maxOperators, statement);
        var result = new Dictionary<string, object?>
        {
            ["source"] = source,
            ["plan_xml_length"] = planXml.Length
        };
        foreach (var (key, value) in summary) result[key] = value;

        var notes = new List<string>();
        if (otherDatabase is not null)
            notes.Add($"This plan was compiled in database {otherDatabase}, not in the one this connection reads.");
        if (source["object_id"] is not null && source["object"] is null) notes.Add(HiddenModuleNameNote);
        if (StatementIndexNote(summary) is { } index) notes.Add(index);
        if (HasDispatcher(summary)) notes.Add(DispatcherNote);
        if (notes.Count > 0) result["notes"] = notes;
        return JsonSerializer.Serialize(result);
    }

    /// <summary>Whether a statement the summary shows is a dispatcher, whose plans are its variants.</summary>
    private static bool HasDispatcher(Dictionary<string, object?> summary) =>
        summary.TryGetValue("statements", out var statements)
        && statements is IEnumerable<Dictionary<string, object?>> shown
        && shown.Any(s => s.TryGetValue("statement_type", out var type) && type as string == "MULTIPLE PLAN");

    /// <summary>What to do when a plan holds more statements than the summary shows in full, or null when it does not.</summary>
    private static string? StatementIndexNote(Dictionary<string, object?> summary) =>
        summary["statements_truncated"] is true
            ? $"The plan holds {summary["statement_count"]} statements: 'statements' shows the {ShowplanSummary.MaxStatements} "
              + "costliest, in the order they run, and 'statement_index' lists every one. Pass a statement_number as "
              + "'statement' for that statement alone."
            : null;

    #endregion
}
