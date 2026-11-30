// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// The settings that change how SQL Server compiles a query, read together: the same statement compiles
/// to a different plan under another compatibility level, estimator, statistics policy or degree of
/// parallelism, and none of these shows in the query itself.
/// </summary>
/// <remarks>
/// Every section is read on its own, and one the login cannot read comes back null with SQL Server's
/// error, rather than failing the call. Microsoft's documentation asks for more permission on some of
/// these views than SQL Server 2025 does in practice (sys.configurations, the Query Store options), so
/// nothing here predicts a failure from the version: each section tries, and says what happened.
/// </remarks>
public sealed partial class SchemaReader
{
    private const string UnreadableSectionsNote =
        "Some sections could not be read by this login; 'unavailable' names each one with SQL Server's error, "
        + "which says which permission is missing.";

    /// <summary>The server options that decide parallelism, memory grants and ad hoc plan caching.</summary>
    private const string PlanConfigurationsSql = """
        SELECT name, CAST(value_in_use AS bigint) AS value_in_use
        FROM sys.configurations
        WHERE name IN (N'max degree of parallelism', N'cost threshold for parallelism',
                       N'optimize for ad hoc workloads', N'max server memory (MB)',
                       N'min memory per query (KB)', N'query wait (s)')
        ORDER BY name;
        """;

    public string GetOptimizerSettings()
    {
        using var conn = OpenConnection();
        var unavailable = new List<UnavailableSection>();

        int majorVersion;
        var server = new Dictionary<string, object?>();
        using (var cmd = CreateCommand(conn, """
            SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)),
                   CAST(SERVERPROPERTY('ProductLevel') AS nvarchar(128)),
                   CAST(SERVERPROPERTY('ProductUpdateLevel') AS nvarchar(128)),
                   CAST(SERVERPROPERTY('Edition') AS nvarchar(128)),
                   CAST(SERVERPROPERTY('ProductMajorVersion') AS int);
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            majorVersion = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
            server["version_name"] = ProductName(majorVersion);
            server["product_version"] = reader.IsDBNull(0) ? null : reader.GetString(0);
            server["product_level"] = reader.IsDBNull(1) ? null : reader.GetString(1);
            server["product_update_level"] = reader.IsDBNull(2) ? null : reader.GetString(2);
            server["edition"] = reader.IsDBNull(3) ? null : reader.GetString(3);
        }

        using (var cmd = CreateCommand(conn, PlanConfigurationsSql))
            server["configurations"] = TryDmvSection(cmd, "server_configurations", unavailable);

        var traceFlags = TryReadGlobalTraceFlags(conn, unavailable);
        server["global_trace_flags"] = traceFlags;

        Dictionary<string, object?> database;
        string databaseName;
        int compatibilityLevel;
        bool autoCreate, autoUpdate, autoUpdateAsync, forcedParameterization, readableSecondary;
        // A readable secondary of an availability group is the one place where the scoped configurations'
        // value_for_secondary applies; it has a replica_id and is read-only.
        using (var cmd = CreateCommand(conn, """
            SELECT name, compatibility_level, is_auto_create_stats_on, is_auto_create_stats_incremental_on,
                   is_auto_update_stats_on, is_auto_update_stats_async_on, is_parameterization_forced,
                   is_read_committed_snapshot_on, snapshot_isolation_state_desc,
                   CAST(CASE WHEN replica_id IS NOT NULL
                              AND CAST(DATABASEPROPERTYEX(name, 'Updateability') AS nvarchar(128)) = N'READ_ONLY'
                             THEN 1 ELSE 0 END AS bit) AS readable_secondary
            FROM sys.databases
            WHERE database_id = DB_ID();
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            databaseName = reader.GetString(0);
            compatibilityLevel = reader.GetByte(1);
            autoCreate = reader.GetBoolean(2);
            autoUpdate = reader.GetBoolean(4);
            autoUpdateAsync = reader.GetBoolean(5);
            forcedParameterization = reader.GetBoolean(6);
            readableSecondary = reader.GetBoolean(9);
            database = new Dictionary<string, object?>
            {
                ["name"] = databaseName,
                ["compatibility_level"] = compatibilityLevel,
                ["auto_create_statistics"] = autoCreate,
                ["auto_create_statistics_incremental"] = reader.GetBoolean(3),
                ["auto_update_statistics"] = autoUpdate,
                ["auto_update_statistics_async"] = autoUpdateAsync,
                ["parameterization"] = forcedParameterization ? "FORCED" : "SIMPLE",
                ["read_committed_snapshot"] = reader.GetBoolean(7),
                ["snapshot_isolation"] = reader.IsDBNull(8) ? null : reader.GetString(8),
                ["readable_secondary"] = readableSecondary
            };
        }

        List<Dictionary<string, object?>>? scoped;
        using (var cmd = CreateCommand(conn, """
            SELECT name, value, value_for_secondary, is_value_default
            FROM sys.database_scoped_configurations
            ORDER BY is_value_default, name;
            """))
            scoped = TryDmvSection(cmd, "scoped_configurations", unavailable);

        List<Dictionary<string, object?>>? queryStoreRows;
        using (var cmd = CreateCommand(conn, """
            SELECT desired_state_desc AS desired_state,
                   actual_state_desc AS actual_state,
                   readonly_reason,
                   current_storage_size_mb,
                   max_storage_size_mb,
                   interval_length_minutes,
                   stale_query_threshold_days,
                   max_plans_per_query,
                   query_capture_mode_desc AS query_capture_mode,
                   size_based_cleanup_mode_desc AS size_based_cleanup_mode,
                   wait_stats_capture_mode_desc AS wait_stats_capture_mode
            FROM sys.database_query_store_options;
            """))
            queryStoreRows = TryDmvSection(cmd, "query_store", unavailable);
        var queryStore = queryStoreRows?.FirstOrDefault();

        var legacy = scoped is null
            ? null
            : ToFlag(ScopedValue(scoped, "LEGACY_CARDINALITY_ESTIMATION", readableSecondary));
        var (model, reason) = CardinalityEstimator(compatibilityLevel, legacy,
            traceFlags?.Contains(9481) == true, traceFlags?.Contains(2312) == true);
        if (scoped is null) reason += "; LEGACY_CARDINALITY_ESTIMATION could not be read";
        if (traceFlags is null) reason += "; the trace flags could not be read";
        database["cardinality_estimator"] = new
        {
            model,
            reason,
            note = "A query hint or a trace flag can change the estimator for one query; a plan's "
                   + "CardinalityEstimationModelVersion shows the model it was compiled with."
        };
        database["query_store"] = queryStore;

        var notes = StatisticsPolicyNotes(autoUpdate, autoUpdateAsync).ToList();
        if (!autoCreate)
            notes.Add("AUTO_CREATE_STATISTICS is OFF: the optimizer creates no statistics on columns that lack "
                      + "them, and estimates predicates on those columns with fixed guesses.");
        if (forcedParameterization)
            notes.Add("PARAMETERIZATION is FORCED: literals in most queries become parameters, so one plan "
                      + "serves every value.");
        if (scoped is not null && ToFlag(ScopedValue(scoped, "PARAMETER_SNIFFING", readableSecondary)) == false)
            notes.Add("PARAMETER_SNIFFING is OFF: parameterized queries are compiled for an average value rather "
                      + "than the first one passed, as with OPTIMIZE FOR UNKNOWN.");
        if (scoped is not null && ScopedValue(scoped, "MAXDOP", readableSecondary) is { } maxdop
            && Convert.ToInt64(maxdop, CultureInfo.InvariantCulture) != 0)
            notes.Add($"The database scoped MAXDOP ({maxdop}) overrides the server's max degree of parallelism "
                      + "for this database.");
        if (readableSecondary)
            notes.Add("This database is a readable secondary replica: where a scoped configuration sets "
                      + "value_for_secondary, that value applies here instead of value, and the estimator and the "
                      + "notes above follow it.");
        notes.AddRange(QueryStoreNotes(queryStore));

        var missing = new List<string?>(UnavailableNotes(unavailable, UnreadableSectionsNote));
        var permissionsCanHelp = unavailable.Any(u => u.Denied);
        if (queryStoreRows is { Count: 0 })
        {
            // SQL Server keeps no Query Store options for the two databases where Query Store cannot run.
            if (databaseName.Equals("master", StringComparison.OrdinalIgnoreCase)
                || databaseName.Equals("tempdb", StringComparison.OrdinalIgnoreCase))
                notes.Add("Query Store does not run in master or tempdb, so query_store is null.");
            else
            {
                // Nothing says why the row is missing elsewhere; a permission is one candidate.
                missing.Add("sys.database_query_store_options returned no row for this database, so query_store is null.");
                permissionsCanHelp = true;
            }
        }

        var visibility = Visibility(missing, permissionsCanHelp);
        if (unavailable.Count > 0) visibility["unavailable"] = unavailable;

        return JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["server"] = server,
            ["database"] = database,
            ["scoped_configurations"] = scoped,
            ["notes"] = notes,
            ["visibility"] = visibility
        });
    }

    /// <summary>
    /// The cardinality estimator a database compiles with by default: the legacy model (70) when
    /// LEGACY_CARDINALITY_ESTIMATION or trace flag 9481 asks for it; below compatibility level 120, the
    /// legacy model too, unless trace flag 2312 selects the model of SQL Server 2014 (120); otherwise the
    /// model of the compatibility level.
    /// </summary>
    /// <remarks>
    /// The documentation says what 2312 does on its own, but not which one prevails when it is on together
    /// with 9481 or LEGACY_CARDINALITY_ESTIMATION, so the reason says that rather than guess.
    /// </remarks>
    internal static (int Model, string Reason) CardinalityEstimator(
        int compatibilityLevel, bool? legacy, bool traceFlag9481, bool traceFlag2312)
    {
        var conflict = traceFlag2312
            ? "; trace flag 2312, which asks for the newer model, is on globally too, and the documentation does "
              + "not say which of the two prevails"
            : "";
        if (legacy == true) return (70, "LEGACY_CARDINALITY_ESTIMATION is ON" + conflict);
        if (traceFlag9481) return (70, "trace flag 9481 is on globally" + conflict);
        if (compatibilityLevel < 120)
            return traceFlag2312
                ? (120, $"trace flag 2312 is on globally, which below compatibility level 120 (here "
                        + $"{compatibilityLevel}) selects the model of SQL Server 2014")
                : (70, $"compatibility level {compatibilityLevel} is below 120");
        return (compatibilityLevel, $"compatibility level {compatibilityLevel}");
    }

    /// <summary>
    /// The trace flags enabled globally, through DBCC TRACESTATUS, which the public role may run. Null,
    /// and listed as unavailable, when it fails; an error that closed the connection fails the call.
    /// </summary>
    private List<int>? TryReadGlobalTraceFlags(SqlConnection conn, List<UnavailableSection> unavailable)
    {
        try
        {
            using var cmd = CreateCommand(conn, "DBCC TRACESTATUS(-1) WITH NO_INFOMSGS;");
            using var reader = cmd.ExecuteReader();
            var flags = new List<int>();
            // Columns: TraceFlag, Status, Global, Session.
            while (reader.Read())
                if (Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture) == 1)
                    flags.Add(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture));
            return flags;
        }
        catch (SqlException ex) when (conn.State == ConnectionState.Open)
        {
            unavailable.Add(UnavailableSection.From("trace_flags", ex));
            return null;
        }
    }

    /// <summary>
    /// The value a scoped configuration has where this connection reads: on a readable secondary, its
    /// value_for_secondary when set (NULL there means the primary's value); everywhere else, its value.
    /// </summary>
    internal static object? ScopedValue(List<Dictionary<string, object?>> scoped, string name, bool readableSecondary)
    {
        var row = scoped.FirstOrDefault(r => string.Equals(r["name"] as string, name, StringComparison.OrdinalIgnoreCase));
        if (row is null) return null;
        return readableSecondary && row.GetValueOrDefault("value_for_secondary") is { } secondary ? secondary : row["value"];
    }

    /// <summary>An ON/OFF setting as sys.database_scoped_configurations stores it: a bit, a number or text.</summary>
    private static bool? ToFlag(object? value) => value switch
    {
        null => null,
        bool b => b,
        string s => s.Equals("ON", StringComparison.OrdinalIgnoreCase) || s == "1"
                    || s.Equals("TRUE", StringComparison.OrdinalIgnoreCase),
        IConvertible c => c.ToInt64(CultureInfo.InvariantCulture) != 0,
        _ => null
    };

    /// <summary>
    /// What sys.database_query_store_options documents for each bit of readonly_reason, the bit map of why a
    /// Query Store asked to READ_WRITE runs READ_ONLY. Several bits can be set at once.
    /// </summary>
    private static readonly (int Bit, string Cause)[] ReadOnlyReasons =
    [
        (1, "the database is read-only"),
        (2, "the database is in single-user mode"),
        (4, "the database is in emergency mode"),
        (8, "the database is a secondary replica"),
        (65536, "Query Store reached max_storage_size_mb"),
        (131072, "the number of distinct statements reached an internal memory limit"),
        (262144, "the data waiting to be written to disk reached an internal memory limit (this passes once it is written)"),
        (524288, "the database reached its disk size limit")
    ];

    /// <summary>The documented causes a readonly_reason carries, in the order of their bits.</summary>
    internal static List<string> QueryStoreReadOnlyCauses(int reason) =>
        ReadOnlyReasons.Where(r => (reason & r.Bit) != 0).Select(r => r.Cause).ToList();

    internal static IEnumerable<string> QueryStoreNotes(Dictionary<string, object?>? queryStore)
    {
        if (queryStore is null) yield break;

        var actual = queryStore["actual_state"] as string;
        var desired = queryStore["desired_state"] as string;

        if (actual == "OFF")
        {
            yield return "Query Store is OFF: no query or plan history is being recorded.";
            yield break;
        }

        if (actual == "READ_ONLY")
        {
            var reason = queryStore["readonly_reason"] is { } r ? Convert.ToInt32(r, CultureInfo.InvariantCulture) : 0;
            var causes = QueryStoreReadOnlyCauses(reason);
            yield return $"Query Store is READ_ONLY (readonly_reason {reason}): it keeps its history but records nothing new"
                         + (causes.Count == 0 ? "." : $", because {string.Join(", and ", causes)}.");
        }

        if (desired is not null && actual is not null && desired != actual)
            yield return $"Query Store's actual state ({actual}) differs from its desired state ({desired}).";

        if (queryStore["current_storage_size_mb"] is { } current && queryStore["max_storage_size_mb"] is { } max)
        {
            var used = Convert.ToDouble(current, CultureInfo.InvariantCulture);
            var limit = Convert.ToDouble(max, CultureInfo.InvariantCulture);
            if (limit > 0 && used / limit >= 0.8)
                yield return $"Query Store uses {used:0} of {limit:0} MB. "
                             + (queryStore["size_based_cleanup_mode"] as string == "AUTO"
                                 ? "With SIZE_BASED_CLEANUP_MODE AUTO it removes the oldest data as it nears the "
                                   + "maximum, so its history may be shorter than stale_query_threshold_days."
                                 : "With size-based cleanup off, it turns READ_ONLY when full.");
        }
    }
}
