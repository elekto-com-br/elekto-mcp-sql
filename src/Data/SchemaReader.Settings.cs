// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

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
        var unavailable = new List<object>();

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
        int compatibilityLevel;
        bool autoCreate, autoUpdate, autoUpdateAsync, forcedParameterization;
        using (var cmd = CreateCommand(conn, """
            SELECT name, compatibility_level, is_auto_create_stats_on, is_auto_create_stats_incremental_on,
                   is_auto_update_stats_on, is_auto_update_stats_async_on, is_parameterization_forced,
                   is_read_committed_snapshot_on, snapshot_isolation_state_desc
            FROM sys.databases
            WHERE database_id = DB_ID();
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            compatibilityLevel = reader.GetByte(1);
            autoCreate = reader.GetBoolean(2);
            autoUpdate = reader.GetBoolean(4);
            autoUpdateAsync = reader.GetBoolean(5);
            forcedParameterization = reader.GetBoolean(6);
            database = new Dictionary<string, object?>
            {
                ["name"] = reader.GetString(0),
                ["compatibility_level"] = compatibilityLevel,
                ["auto_create_statistics"] = autoCreate,
                ["auto_create_statistics_incremental"] = reader.GetBoolean(3),
                ["auto_update_statistics"] = autoUpdate,
                ["auto_update_statistics_async"] = autoUpdateAsync,
                ["parameterization"] = forcedParameterization ? "FORCED" : "SIMPLE",
                ["read_committed_snapshot"] = reader.GetBoolean(7),
                ["snapshot_isolation"] = reader.IsDBNull(8) ? null : reader.GetString(8)
            };
        }

        List<Dictionary<string, object?>>? scoped;
        using (var cmd = CreateCommand(conn, """
            SELECT name, value, value_for_secondary, is_value_default
            FROM sys.database_scoped_configurations
            ORDER BY is_value_default, name;
            """))
            scoped = TryDmvSection(cmd, "scoped_configurations", unavailable);

        Dictionary<string, object?>? queryStore;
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
            queryStore = TryDmvSection(cmd, "query_store", unavailable)?.FirstOrDefault();

        var legacy = scoped is null ? null : ToFlag(ScopedValue(scoped, "LEGACY_CARDINALITY_ESTIMATION"));
        var (model, reason) = CardinalityEstimator(compatibilityLevel, legacy, traceFlags?.Contains(9481) == true);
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

        var notes = new List<string>();
        if (autoUpdateAsync) notes.Add(AsyncStatisticsNote);
        if (!autoUpdate) notes.Add(AutoUpdateOffNote);
        if (!autoCreate)
            notes.Add("AUTO_CREATE_STATISTICS is OFF: the optimizer creates no statistics on columns that lack "
                      + "them, and estimates predicates on those columns with fixed guesses.");
        if (forcedParameterization)
            notes.Add("PARAMETERIZATION is FORCED: literals in most queries become parameters, so one plan "
                      + "serves every value.");
        if (scoped is not null && ToFlag(ScopedValue(scoped, "PARAMETER_SNIFFING")) == false)
            notes.Add("PARAMETER_SNIFFING is OFF: parameterized queries are compiled for an average value rather "
                      + "than the first one passed, as with OPTIMIZE FOR UNKNOWN.");
        if (scoped is not null && ScopedValue(scoped, "MAXDOP") is { } maxdop
            && Convert.ToInt64(maxdop, CultureInfo.InvariantCulture) != 0)
            notes.Add($"The database scoped MAXDOP ({maxdop}) overrides the server's max degree of parallelism "
                      + "for this database.");
        notes.AddRange(QueryStoreNotes(queryStore));

        var visibility = Visibility([unavailable.Count == 0 ? null : UnreadableSectionsNote]);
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
    /// LEGACY_CARDINALITY_ESTIMATION or trace flag 9481 asks for it, or below compatibility level 120;
    /// otherwise the model of the compatibility level.
    /// </summary>
    internal static (int Model, string Reason) CardinalityEstimator(int compatibilityLevel, bool? legacy, bool traceFlag9481)
    {
        if (legacy == true) return (70, "LEGACY_CARDINALITY_ESTIMATION is ON");
        if (traceFlag9481) return (70, "trace flag 9481 is on globally");
        if (compatibilityLevel < 120) return (70, $"compatibility level {compatibilityLevel} is below 120");
        return (compatibilityLevel, $"compatibility level {compatibilityLevel}");
    }

    /// <summary>
    /// The trace flags enabled globally, through DBCC TRACESTATUS, which the public role may run. Null,
    /// and listed as unavailable, when it fails.
    /// </summary>
    private List<int>? TryReadGlobalTraceFlags(SqlConnection conn, List<object> unavailable)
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
        catch (SqlException ex)
        {
            unavailable.Add(new { section = "trace_flags", error_number = ex.Number, error = ex.Message });
            return null;
        }
    }

    private static object? ScopedValue(List<Dictionary<string, object?>> scoped, string name) =>
        scoped.FirstOrDefault(r => string.Equals(r["name"] as string, name, StringComparison.OrdinalIgnoreCase))?["value"];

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

    private static IEnumerable<string> QueryStoreNotes(Dictionary<string, object?>? queryStore)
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
            yield return $"Query Store is READ_ONLY (readonly_reason {reason}): it keeps its history but records nothing new."
                         + (reason == 65536 ? " It reached max_storage_size_mb." : "");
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
