// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// What the connected login can see, and saying so when it is not everything.
/// </summary>
/// <remarks>
/// <para>
/// SQL Server's catalog views show only the objects the login holds some permission on (metadata
/// visibility), and they filter the rest out without an error. A login in <c>db_datareader</c> alone
/// lists every table, but not a single procedure it cannot execute; <c>sys.sql_modules</c> returns the
/// modules it can see with a NULL definition; <c>sys.sql_expression_dependencies</c> returns only the
/// references of modules whose definition it can see. Every one of those comes back as a normal,
/// well-formed, short answer.
/// </para>
/// <para>
/// A short answer that reads as a complete one is the failure <c>query_table</c>'s <c>truncated</c>
/// flag exists to prevent, and it is worse here, because the caller has no way to find out from the
/// data. So the server checks the permissions that decide visibility and says when they are missing.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    private const string CheckPermissionsHint =
        "Call check_permissions for what this login is missing and the GRANT statements that fix it.";

    private const string NoViewDefinitionNote =
        "The login lacks VIEW DEFINITION on the database. SQL Server then leaves out, without any "
        + "error, every procedure, function and view the login holds no permission on, so their "
        + "listings and counts may be short.";

    private const string NoTableVisibilityNote =
        "The login has neither SELECT nor VIEW DEFINITION on the database, so tables and views it "
        + "holds no permission on are left out of listings and counts.";

    private const string NoSqlDependenciesNote =
        "The login cannot SELECT from sys.sql_expression_dependencies, so references from views, "
        + "procedures and functions are not reported.";

    private const string FilteredSqlDependenciesNote =
        "Without VIEW DEFINITION on the database, sys.sql_expression_dependencies returns only the "
        + "references of modules whose definition the login can see, so module references may be missing.";

    private const string NoServerStateNote =
        "The login cannot read the index usage and missing-index DMVs, which need VIEW SERVER STATE "
        + "(or, from SQL Server 2022, VIEW SERVER PERFORMANCE STATE).";

    private const string FailedSectionsNote =
        "Some sections failed for a reason other than a missing permission; 'unavailable' names each one with "
        + "SQL Server's error. A timeout or a deadlock may pass on a second call.";

    /// <summary>
    /// A section SQL Server would not read, as 'visibility.unavailable' lists it: the section, the error
    /// number and SQL Server's message. Whether the error was a refused permission is not listed; it decides
    /// the notes, and whether check_permissions can help.
    /// </summary>
    internal sealed record UnavailableSection(
        [property: JsonPropertyName("section")] string Section,
        [property: JsonPropertyName("error_number")] int ErrorNumber,
        [property: JsonPropertyName("error")] string Error,
        [property: JsonIgnore] bool Denied)
    {
        public static UnavailableSection From(string section, SqlException ex) =>
            new(section, ex.Number, ex.Message, SqlErrorHint.IsPermission(ex));
    }

    private static readonly string[] SystemSchemas =
    [
        "sys", "guest", "INFORMATION_SCHEMA",
        "db_owner", "db_accessadmin", "db_securityadmin", "db_ddladmin", "db_backupoperator",
        "db_datareader", "db_datawriter", "db_denydatareader", "db_denydatawriter"
    ];

    /// <summary>Permissions that, granted on the database, let the login change data or schema.</summary>
    private static readonly string[] WritePermissions =
    [
        "INSERT", "UPDATE", "DELETE", "ALTER", "CONTROL", "TAKE OWNERSHIP", "ALTER ANY SCHEMA",
        "CREATE TABLE", "CREATE VIEW", "CREATE PROCEDURE", "CREATE FUNCTION", "CREATE SCHEMA"
    ];

    /// <summary>
    /// The handful of facts that decide what the other tools can see, read in one round trip.
    /// </summary>
    internal sealed record AccessProbe(
        bool ViewDefinition,
        bool SelectOnDatabase,
        bool ReadSqlDependencies,
        bool ReadServerState,
        int ModulesVisible,
        int ModulesDefinitionHidden,
        int ProductMajorVersion,
        bool ReadDatabaseState)
    {
        /// <summary>Every procedure, function and view is visible, with its definition.</summary>
        public bool ModulesComplete => ViewDefinition;

        /// <summary>Every table and view is visible.</summary>
        public bool TablesComplete => ViewDefinition || SelectOnDatabase;

        /// <summary>Module references are reported for every module.</summary>
        public bool SqlDependenciesComplete => ReadSqlDependencies && ViewDefinition;
    }

    internal AccessProbe ProbeAccess(SqlConnection conn)
    {
        // HAS_PERMS_BY_NAME answers NULL for a permission the server does not know, which is how
        // VIEW SERVER PERFORMANCE STATE reads before SQL Server 2022; then VIEW SERVER STATE decides.
        // The same holds for VIEW DATABASE PERFORMANCE STATE and VIEW DATABASE STATE, and both count
        // a permission implied from the server, so VIEW SERVER STATE answers yes for the database too.
        // The database name goes quoted: unquoted, a name with a dot in it answers 0 even for sysadmin.
        using var cmd = CreateDiagnosticCommand(conn, """
            SELECT
                CAST(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), 'DATABASE', 'VIEW DEFINITION') AS bit),
                CAST(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), 'DATABASE', 'SELECT') AS bit),
                CAST(ISNULL(HAS_PERMS_BY_NAME('sys.sql_expression_dependencies', 'OBJECT', 'SELECT'), 0) AS bit),
                CAST(ISNULL(COALESCE(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE'),
                                     HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE')), 0) AS bit),
                (SELECT COUNT(*) FROM sys.sql_modules),
                (SELECT COUNT(*) FROM sys.sql_modules WHERE definition IS NULL),
                CAST(SERVERPROPERTY('ProductMajorVersion') AS int),
                CAST(ISNULL(COALESCE(HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), 'DATABASE', 'VIEW DATABASE PERFORMANCE STATE'),
                                     HAS_PERMS_BY_NAME(QUOTENAME(DB_NAME()), 'DATABASE', 'VIEW DATABASE STATE')), 0) AS bit);
            """);
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return new AccessProbe(
            reader.GetBoolean(0),
            reader.GetBoolean(1),
            reader.GetBoolean(2),
            reader.GetBoolean(3),
            reader.GetInt32(4),
            reader.GetInt32(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            reader.GetBoolean(7));
    }

    /// <summary>
    /// The block a response carries to say whether it shows everything. <c>complete</c> is always
    /// present; the notes and the hint appear only when something is missing.
    /// </summary>
    /// <param name="notes">What is missing, one note each; nulls are skipped.</param>
    /// <param name="permissionsCanHelp">
    /// False when check_permissions would find nothing missing, as when a DENY on one object or a failed
    /// DBCC is the cause: the hint would then send the caller round in a circle.
    /// </param>
    private static Dictionary<string, object?> Visibility(IEnumerable<string?> notes, bool permissionsCanHelp = true)
    {
        var missing = notes.Where(n => n is not null).ToList();
        var block = new Dictionary<string, object?> { ["complete"] = missing.Count == 0 };
        if (missing.Count == 0) return block;

        block["notes"] = missing;
        if (permissionsCanHelp) block["hint"] = CheckPermissionsHint;
        return block;
    }

    /// <summary>
    /// The notes for the sections SQL Server would not read: <paramref name="deniedNote"/> when it refused
    /// some for a missing permission, and another when some failed for a reason no permission fixes, such
    /// as a timeout or a deadlock.
    /// </summary>
    internal static IEnumerable<string> UnavailableNotes(IReadOnlyCollection<UnavailableSection> unavailable, string deniedNote)
    {
        if (unavailable.Any(u => u.Denied)) yield return deniedNote;
        if (unavailable.Any(u => !u.Denied)) yield return FailedSectionsNote;
    }

    private static string? DefinitionsHiddenNote(AccessProbe probe) =>
        probe.ModulesDefinitionHidden == 0
            ? null
            : $"{probe.ModulesDefinitionHidden} of the {probe.ModulesVisible} visible views, procedures "
              + "and functions have their definition hidden from this login.";

    private static string? SqlDependenciesNote(AccessProbe probe) =>
        !probe.ReadSqlDependencies ? NoSqlDependenciesNote
        : !probe.ViewDefinition ? FilteredSqlDependenciesNote
        : null;

    /// <summary>
    /// Reports what the connected login is, what it holds, what each tool can therefore see, the
    /// GRANT statements that would complete it, and whether the login could write.
    /// </summary>
    public string CheckPermissions()
    {
        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);

        string login, originalLogin, user, database, productVersion, edition;
        using (var cmd = CreateCommand(conn, """
            SELECT SUSER_SNAME(), ORIGINAL_LOGIN(), USER_NAME(), DB_NAME(),
                   CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)),
                   CAST(SERVERPROPERTY('Edition') AS nvarchar(128));
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            login = reader.GetString(0);
            originalLogin = reader.GetString(1);
            user = reader.GetString(2);
            database = reader.GetString(3);
            productVersion = reader.IsDBNull(4) ? "" : reader.GetString(4);
            edition = reader.IsDBNull(5) ? "" : reader.GetString(5);
        }

        // sys.user_token and sys.login_token list the token's roles and groups, nested ones included,
        // without needing VIEW DEFINITION on the principals.
        var databaseRoles = ReadStrings(conn,
            "SELECT name FROM sys.user_token WHERE type = 'ROLE' ORDER BY name;");
        var serverRoles = ReadStrings(conn,
            "SELECT name FROM sys.login_token WHERE type = 'SERVER ROLE' ORDER BY name;");
        var windowsGroups = ReadStrings(conn,
            "SELECT name FROM sys.login_token WHERE type = 'WINDOWS GROUP' ORDER BY name;");
        var databasePermissions = ReadStrings(conn,
            "SELECT permission_name FROM fn_my_permissions(NULL, 'DATABASE') ORDER BY permission_name;");
        var serverPermissions = ReadStrings(conn,
            "SELECT permission_name FROM fn_my_permissions(NULL, 'SERVER') ORDER BY permission_name;");

        var deniedQueryStoreViews = probe.ReadDatabaseState ? DeniedQueryStoreViews(conn) : [];
        var showplan = ReadShowplanAccess(conn);
        var serverState = ReadServerStateAccess(conn);
        var needs = new GrantNeeds(
            ViewDefinition: !probe.ViewDefinition,
            SelectOnDatabase: !probe.SelectOnDatabase,
            SqlDependencies: !probe.ReadSqlDependencies,
            // A DENY of it, which the plan_cache_and_activity area names, no GRANT lifts.
            ServerState: !probe.ReadServerState && !serverState.Denied,
            // Holding the server permission, the login can lack the database one only through a DENY, which no
            // GRANT lifts; the query_store area says so instead. A DENY of the server one refuses the database one in
            // every database too, whatever is granted there (measured on SQL Server 2025).
            DatabaseState: !probe.ReadDatabaseState && !probe.ReadServerState && !serverState.Denied,
            // Likewise a DENY of SHOWPLAN, which the estimated_plan area names.
            ShowPlan: !showplan.Granted && !showplan.Denied);

        var result = new Dictionary<string, object?>
        {
            ["identity"] = new
            {
                login,
                original_login = originalLogin,
                database_user = user,
                database,
                server_version = new
                {
                    major = probe.ProductMajorVersion,
                    name = ProductName(probe.ProductMajorVersion),
                    product_version = productVersion,
                    edition
                }
            },
            ["roles"] = new { database = databaseRoles, server = serverRoles, windows_groups = windowsGroups },
            ["database_permissions"] = databasePermissions,
            ["server_permissions"] = serverPermissions,
            ["modules"] = new
            {
                visible = probe.ModulesVisible,
                definition_hidden = probe.ModulesDefinitionHidden
            }
        };

        // Without VIEW DEFINITION on the database it may still be granted schema by schema, which
        // the database-level check cannot see; this says which schemas are fully readable.
        if (!probe.ViewDefinition)
            result["schema_view_definition"] = ReadSchemaViewDefinition(conn);

        result["tools"] = DescribeTools(probe, user, login, deniedQueryStoreViews, showplan, serverState);
        result["grant_script"] = BuildGrantScript(database, user, login, probe.ProductMajorVersion, needs);
        if (windowsGroups.Count > 0)
            result["grant_note"] =
                "This is a Windows login. If it reaches the database through one of its groups rather than "
                + "a user of its own, the GRANT goes to that group's user or login instead.";
        result["write_access"] = DescribeWriteAccess(conn, databasePermissions);

        return JsonSerializer.Serialize(result);
    }

    private object ReadSchemaViewDefinition(SqlConnection conn)
    {
        var excluded = string.Join(", ", SystemSchemas.Select(s => $"'{s}'"));
        using var cmd = CreateCommand(conn, $"""
            SELECT s.name,
                   CAST(HAS_PERMS_BY_NAME(QUOTENAME(s.name), 'SCHEMA', 'VIEW DEFINITION') AS bit)
            FROM sys.schemas s
            WHERE s.name NOT IN ({excluded})
            ORDER BY s.name;
            """);
        var granted = new List<string>();
        var missing = new List<string>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            (reader.GetBoolean(1) ? granted : missing).Add(reader.GetString(0));

        return new { granted, missing };
    }

    private static List<object> DescribeTools(
        AccessProbe probe, string user, string login, List<string> deniedQueryStoreViews, ShowplanAccess showplan,
        ServerStateAccess serverState)
    {
        var u = QuoteName(user);
        var serverPermission = ServerStatePermission(probe.ProductMajorVersion);
        var serverStateDenied = !probe.ReadServerState && serverState.Denied;
        var tools = new List<object>
        {
            new
            {
                area = "tables_and_views",
                tools = new[] { "list_tables", "list_views", "get_table_schema", "find_columns",
                                "get_schema_summary", "compare_schemas", "query_table", "get_data_profile",
                                "get_table_statistics" },
                status = probe.SelectOnDatabase ? "complete" : "partial",
                effect = probe.SelectOnDatabase ? null
                    : probe.ViewDefinition
                        ? "Every table and view is listed, but only those the login holds SELECT on can be queried, profiled or have their statistics read."
                        : "Only tables and views the login holds a permission on are listed, and only those it holds SELECT on can be queried or have their statistics read.",
                missing = probe.SelectOnDatabase ? null : "SELECT on the database (db_datareader)",
                grant = probe.SelectOnDatabase ? null : $"ALTER ROLE db_datareader ADD MEMBER {u};"
            },
            new
            {
                area = "module_definitions",
                tools = new[] { "list_procedures", "list_functions", "get_procedure_definition",
                                "get_function_definition", "get_view_definition", "get_database_overview" },
                status = probe.ViewDefinition ? "complete" : "partial",
                effect = probe.ViewDefinition ? null
                    : $"Procedures and functions the login holds no permission on are left out without an error. "
                      + $"Of the {probe.ModulesVisible} views, procedures and functions it can see, "
                      + $"{probe.ModulesDefinitionHidden} have their definition hidden.",
                missing = probe.ViewDefinition ? null : "VIEW DEFINITION on the database",
                grant = probe.ViewDefinition ? null : $"GRANT VIEW DEFINITION TO {u};"
            },
            new
            {
                area = "sql_dependencies",
                tools = new[] { "get_dependency_graph", "generate_dependency_dot", "get_table_usage",
                                "list_procedures (referenced_object_count)", "list_functions (referenced_object_count)" },
                status = !probe.ReadSqlDependencies ? "unavailable" : probe.ViewDefinition ? "complete" : "partial",
                effect = SqlDependenciesNote(probe),
                missing = (probe.ReadSqlDependencies, probe.ViewDefinition) switch
                {
                    (true, true) => null,
                    (true, false) => "VIEW DEFINITION on the database",
                    (false, true) => "SELECT on sys.sql_expression_dependencies",
                    (false, false) => "SELECT on sys.sql_expression_dependencies and VIEW DEFINITION on the database"
                },
                grant = (probe.ReadSqlDependencies, probe.ViewDefinition) switch
                {
                    (true, true) => null,
                    (true, false) => $"GRANT VIEW DEFINITION TO {u};",
                    (false, true) => $"GRANT SELECT ON sys.sql_expression_dependencies TO {u};",
                    (false, false) => $"GRANT VIEW DEFINITION TO {u}; GRANT SELECT ON sys.sql_expression_dependencies TO {u};"
                }
            },
            new
            {
                area = "index_usage",
                tools = new[] { "get_index_health (unused_indexes, missing_index_suggestions)" },
                status = probe.ReadServerState ? "complete" : "partial",
                effect = probe.ReadServerState ? null
                    : "get_index_health returns duplicate_indexes only; the sections that read DMVs come back unavailable.",
                missing = probe.ReadServerState ? null
                    : serverStateDenied ? serverPermission + " on the server (denied)"
                    : serverPermission + " on the server",
                grant = probe.ReadServerState || serverStateDenied ? null
                    : $"USE master; GRANT {serverPermission} TO {QuoteName(login)};"
            },
            DescribeQueryStore(probe, u, deniedQueryStoreViews, serverState),
            DescribePlanCacheAndActivity(probe, serverState, login, u),
            DescribeEstimatedPlan(showplan, u)
        };
        return tools;
    }

    /// <summary>
    /// The plan_cache_and_activity area. The server permission decides it: without it the plan cache DMVs fail, and the
    /// request and session DMVs show the login its own session alone, so both tools fail rather than answer short. A
    /// DENY of it is named, since no GRANT lifts one. With it, but without VIEW DEFINITION, the tools work and cannot
    /// name most modules.
    /// </summary>
    private static object DescribePlanCacheAndActivity(AccessProbe probe, ServerStateAccess serverState, string login, string u)
    {
        const string Note =
            "With it, get_active_requests shows the login, host name, program and SQL text of other sessions, which can "
            + "carry literal values.";

        var permission = ServerStatePermission(probe.ProductMajorVersion);
        var (status, effect, missing, grant) =
            probe.ReadServerState && probe.ViewDefinition
                ? ("complete", (string?)null, (string?)null, (string?)null)
            : probe.ReadServerState
                ? ("partial",
                   "The tools work, but SQL Server hides the name of every procedure, function and trigger the login holds "
                   + "no permission on: such a module shows by its object_id alone, and find_cached_queries cannot find it "
                   + "by object_name.",
                   "VIEW DEFINITION on the database",
                   $"GRANT VIEW DEFINITION TO {u};")
            : serverState.Denied
                ? ("unavailable",
                   $"find_cached_queries, get_active_requests and get_query_plan_summary with a plan_handle fail: {permission} "
                   + $"is denied on the server to {string.Join(", ", serverState.DeniedTo.Select(QuoteName))}, and no GRANT "
                   + "lifts a DENY: a server administrator has to revoke it.",
                   permission + " on the server (denied)",
                   null)
                : ("unavailable",
                   "find_cached_queries, get_active_requests and get_query_plan_summary with a plan_handle fail, saying which "
                   + "GRANT adds the permission: SQL Server refuses the plan cache, and shows the login its own session "
                   + "alone, without an error.",
                   permission + " on the server" + (probe.ProductMajorVersion >= 16 ? " (VIEW SERVER STATE implies it)" : ""),
                   $"USE master; GRANT {permission} TO {QuoteName(login)};");

        return new { area = "plan_cache_and_activity", tools = PlanCacheTools, status, effect, missing, grant, note = Note };
    }

    private static readonly string[] PlanCacheTools =
        ["find_cached_queries", "get_active_requests", "get_query_plan_summary (plan_handle)"];

    /// <summary>
    /// The estimated_plan area. SHOWPLAN on the database decides it; a DENY of it is named, since no GRANT lifts one.
    /// What each mode needs besides is per object, so the note says it rather than the status.
    /// </summary>
    private static object DescribeEstimatedPlan(ShowplanAccess showplan, string u)
    {
        const string Note =
            "Compiling a procedure also needs EXECUTE on it, which lets the login run that procedure too, outside "
            + "this server, with every change it makes; compiling a query needs SELECT on what it reads.";

        var (status, effect, missing, grant) =
            showplan.Granted
                ? ("complete", (string?)null, (string?)null, (string?)null)
            : showplan.DeniedTo.Count > 0
                ? ("unavailable",
                   $"get_estimated_plan fails: SHOWPLAN is denied in this database to "
                   + $"{string.Join(", ", showplan.DeniedTo.Select(QuoteName))}, and no GRANT lifts a DENY: the database "
                   + "owner has to revoke it.",
                   "SHOWPLAN on the database (denied)",
                   null)
            : showplan.AlterTrace
                ? ("unavailable",
                   "get_estimated_plan fails: the login holds ALTER TRACE on the server, which implies SHOWPLAN, so a "
                   + "DENY in this database takes it away, and no GRANT lifts a DENY: the database owner has to revoke it.",
                   "SHOWPLAN on the database (denied)",
                   null)
                : ("unavailable",
                   "get_estimated_plan fails: SQL Server will not compile plans for this login.",
                   "SHOWPLAN on the database (ALTER TRACE on the server implies it)",
                   $"GRANT SHOWPLAN TO {u};");

        return new { area = "estimated_plan", tools = EstimatedPlanTools, status, effect, missing, grant, note = Note };
    }

    private static readonly string[] EstimatedPlanTools = ["get_estimated_plan"];

    /// <summary>
    /// The query_store area. The tools fail without the database permission, which a DENY of the server one also takes
    /// away in every database, or when SELECT on one of the views was denied or revoked; without VIEW DEFINITION they
    /// work but cannot name most modules.
    /// </summary>
    private static object DescribeQueryStore(AccessProbe probe, string u, List<string> deniedViews, ServerStateAccess serverState)
    {
        var permission = DatabaseStatePermission(probe.ProductMajorVersion);
        var views = string.Join(", ", deniedViews.Select(v => "sys." + v));
        var (status, effect, missing, grant) =
            !probe.ReadDatabaseState && probe.ReadServerState
                ? ("unavailable",
                   $"The Query Store tools fail: the login holds {ServerStatePermission(probe.ProductMajorVersion)} on the "
                   + $"server, which implies {permission}, so a DENY in this database takes it away, and no GRANT lifts "
                   + "a DENY: the database owner has to revoke it.",
                   $"{permission} on the database (denied)",
                   (string?)null)
            : !probe.ReadDatabaseState && serverState.Denied
                ? ("unavailable",
                   $"The Query Store tools fail: {serverState.Permission} is denied on the server to "
                   + $"{string.Join(", ", serverState.DeniedTo.Select(QuoteName))}, which refuses {permission} in every "
                   + "database as well, whatever is granted there, and no GRANT lifts a DENY: a server administrator has "
                   + "to revoke it.",
                   $"{permission} on the database (denied on the server)",
                   (string?)null)
            : !probe.ReadDatabaseState
                ? ("unavailable",
                   "The Query Store tools fail: SQL Server denies the login the Query Store views.",
                   permission + " on the database (VIEW SERVER STATE implies it)",
                   $"GRANT {permission} TO {u};")
            : deniedViews.Count > 0
                ? ("unavailable",
                   $"The Query Store tools fail: SELECT on {views} is denied to the login, or was revoked from public, "
                   + "which every database grants it to. No GRANT to the login lifts a DENY: the database owner has to "
                   + "revoke it, or grant SELECT to public again.",
                   "SELECT on " + views,
                   null)
            : !probe.ViewDefinition
                ? ("partial",
                   "The Query Store tools work, but SQL Server hides the name of every procedure, function and trigger "
                   + "the login holds no permission on: a query such a module runs shows object null with its object_id, "
                   + "and find_query_store_queries cannot find the module by object_name.",
                   "VIEW DEFINITION on the database",
                   $"GRANT VIEW DEFINITION TO {u};")
            : ("complete", (string?)null, (string?)null, (string?)null);

        return new { area = "query_store", tools = QueryStoreTools, status, effect, missing, grant };
    }

    private static readonly string[] QueryStoreTools =
    [
        "list_query_store_regressions", "find_query_store_queries", "get_query_store_history", "get_query_plan_summary (plan_id)"
    ];

    /// <summary>Which permissions <see cref="BuildGrantScript"/> should grant.</summary>
    internal sealed record GrantNeeds(
        bool ViewDefinition, bool SelectOnDatabase, bool SqlDependencies, bool ServerState, bool DatabaseState = false,
        bool ShowPlan = false)
    {
        public bool Any => ViewDefinition || SelectOnDatabase || SqlDependencies || ServerState || DatabaseState || ShowPlan;

        /// <summary>The server permission, granted too, already implies the database one in every database.</summary>
        public bool DatabaseStateOnItsOwn => DatabaseState && !ServerState;
    }

    /// <summary>
    /// The statements that give the login what it is missing, in the syntax of the server's version.
    /// Database permissions go to the database user; the server one goes to the login, from master.
    /// Null when nothing is missing.
    /// </summary>
    /// <remarks>
    /// Each area in the report names its own minimal grant; this script is the union of them, so it
    /// drops what another line already covers.
    /// </remarks>
    internal static string? BuildGrantScript(string database, string user, string login, int productMajorVersion, GrantNeeds needs)
    {
        if (!needs.Any) return null;

        var lines = new List<string>();
        if (needs.ViewDefinition || needs.SelectOnDatabase || needs.SqlDependencies || needs.DatabaseStateOnItsOwn
            || needs.ShowPlan)
        {
            lines.Add($"USE {QuoteName(database)};");
            if (needs.SelectOnDatabase) lines.Add($"ALTER ROLE db_datareader ADD MEMBER {QuoteName(user)};");
            if (needs.ViewDefinition) lines.Add($"GRANT VIEW DEFINITION TO {QuoteName(user)};");
            // db_datareader already carries SELECT on the view; granting it again would only be noise.
            if (needs.SqlDependencies && !needs.SelectOnDatabase)
                lines.Add($"GRANT SELECT ON sys.sql_expression_dependencies TO {QuoteName(user)};");
            if (needs.DatabaseStateOnItsOwn)
                lines.Add($"GRANT {DatabaseStatePermission(productMajorVersion)} TO {QuoteName(user)};");
            // EXECUTE, which compiling a procedure needs too, stays out: it is per procedure, and lets the login run it.
            if (needs.ShowPlan) lines.Add($"GRANT SHOWPLAN TO {QuoteName(user)};");
        }

        if (needs.ServerState)
        {
            lines.Add("USE master;");
            lines.Add($"GRANT {ServerStatePermission(productMajorVersion)} TO {QuoteName(login)};");
        }

        return string.Join("\n", lines);
    }

    /// <summary>
    /// SQL Server 2022 (major version 16) split VIEW SERVER STATE into finer permissions, and the
    /// index DMVs need only the performance one. Earlier versions know only VIEW SERVER STATE.
    /// </summary>
    internal static string ServerStatePermission(int productMajorVersion) =>
        productMajorVersion >= 16 ? "VIEW SERVER PERFORMANCE STATE" : "VIEW SERVER STATE";

    /// <summary>
    /// The database-level counterpart, which the Query Store views need: SQL Server 2022 split it the same
    /// way, and the performance half is enough.
    /// </summary>
    internal static string DatabaseStatePermission(int productMajorVersion) =>
        productMajorVersion >= 16 ? "VIEW DATABASE PERFORMANCE STATE" : "VIEW DATABASE STATE";

    internal static string ProductName(int productMajorVersion) => productMajorVersion switch
    {
        14 => "SQL Server 2017",
        15 => "SQL Server 2019",
        16 => "SQL Server 2022",
        17 => "SQL Server 2025",
        _ => $"SQL Server (major version {productMajorVersion})"
    };

    private static string QuoteName(string name) => $"[{name.Replace("]", "]]")}]";

    /// <summary>
    /// The other side of the README's advice to use a read-only account: says when this one is not.
    /// </summary>
    /// <remarks>
    /// Database-level permissions and role memberships are not enough on their own: a GRANT on a
    /// schema or a single object never shows at that level, and an account named "read-only" with
    /// INSERT on a dozen tables is exactly what this exists to catch. <c>sys.database_permissions</c>,
    /// filtered to the principals in the login's token, covers those. EXECUTE is listed but does not
    /// decide the verdict: this server never executes anything, and nearly every database grants it
    /// to public on the diagram procedures.
    /// </remarks>
    private object DescribeWriteAccess(SqlConnection conn, List<string> databasePermissions)
    {
        var writerRoles = new List<string>();
        using (var cmd = CreateCommand(conn, """
            SELECT IS_SRVROLEMEMBER('sysadmin'), IS_MEMBER('db_owner'), IS_MEMBER('db_datawriter'), IS_MEMBER('db_ddladmin');
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            string[] names = ["sysadmin", "db_owner", "db_datawriter", "db_ddladmin"];
            for (var i = 0; i < names.Length; i++)
                if (!reader.IsDBNull(i) && reader.GetInt32(i) == 1)
                    writerRoles.Add(names[i]);
        }

        var writeOnDatabase = databasePermissions
            .Where(p => WritePermissions.Contains(p, StringComparer.OrdinalIgnoreCase))
            .ToList();

        var grants = new List<Dictionary<string, object?>>();
        using (var cmd = CreateCommand(conn, """
            SELECT dp.class_desc,
                   dp.permission_name,
                   USER_NAME(dp.grantee_principal_id) AS grantee,
                   COUNT(*) AS grant_count
            FROM sys.database_permissions dp
            WHERE dp.grantee_principal_id IN (SELECT principal_id FROM sys.user_token)
              AND dp.state IN ('G', 'W')
              AND dp.class IN (1, 3)
              AND dp.permission_name IN ('INSERT', 'UPDATE', 'DELETE', 'ALTER', 'CONTROL', 'TAKE OWNERSHIP', 'EXECUTE')
            GROUP BY dp.class_desc, dp.permission_name, dp.grantee_principal_id
            ORDER BY dp.permission_name, dp.class_desc, grantee;
            """))
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                grants.Add(new Dictionary<string, object?>
                {
                    ["scope"] = reader.GetString(0) == "SCHEMA" ? "schema" : "object",
                    ["permission"] = reader.GetString(1),
                    ["grantee"] = reader.IsDBNull(2) ? null : reader.GetString(2),
                    ["count"] = reader.GetInt32(3)
                });
            }
        }

        var writeGrants = grants.Where(g => (string)g["permission"]! != "EXECUTE").ToList();
        var readOnly = writerRoles.Count == 0 && writeOnDatabase.Count == 0 && writeGrants.Count == 0;

        return new
        {
            read_only = readOnly,
            roles = writerRoles,
            database_permissions = writeOnDatabase,
            schema_and_object_grants = grants,
            note = readOnly
                ? "No role, database permission or schema/object GRANT lets this login change data or schema. "
                  + "EXECUTE grants, if listed, are not counted: this server never executes procedures (get_estimated_plan "
                  + "only compiles them), though the login itself can run them elsewhere, with whatever they change."
                : "This login can change data or schema. The server itself only reads, but the README recommends "
                  + "a read-only account so that nothing else holding these credentials can write either."
        };
    }

    private List<string> ReadStrings(SqlConnection conn, string sql)
    {
        using var cmd = CreateCommand(conn, sql);
        using var reader = cmd.ExecuteReader();
        var values = new List<string>();
        while (reader.Read())
            if (!reader.IsDBNull(0)) values.Add(reader.GetString(0));
        return values;
    }
}
