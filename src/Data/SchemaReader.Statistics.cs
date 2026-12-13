// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Data.SqlTypes;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// What the optimizer believes about a table: its statistics, their histograms, and how far each one is
/// from the automatic update that would refresh it.
/// </summary>
/// <remarks>
/// <para>
/// A plan that changes from one day to the next is often a plan compiled from statistics that no longer
/// describe the data: a date past the last histogram step, rows the statistic has not seen since it was
/// last updated. None of that reaches query_table, because sys.dm_db_stats_properties and
/// sys.dm_db_stats_histogram are functions that take arguments, and get_data_profile measures the data
/// itself rather than what the optimizer was told about it.
/// </para>
/// <para>
/// Both functions return no rows, without an error, for a statistic whose columns the login cannot
/// SELECT. A statistic listed with nothing in it would read as an empty one, so each one says whether
/// its contents were visible.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    private const string DynamicThresholdRule =
        "MIN(500 + 20% of rows, SQRT(1000 * rows)), rounded down, where rows is the table's row count when the "
        + "statistic was last updated: the dynamic threshold of compatibility level 130 and later. 500 for a "
        + "table of 500 rows or fewer.";

    private const string TraceFlag2371Rule =
        "MIN(500 + 20% of rows, SQRT(1000 * rows)), rounded down, where rows is the table's row count when the "
        + "statistic was last updated: the dynamic threshold, which trace flag 2371 turns on below compatibility "
        + "level 130. 500 for a table of 500 rows or fewer.";

    private const string FixedThresholdRule =
        "500 + 20% of rows, rounded down, where rows is the table's row count when the statistic was last "
        + "updated: the threshold below compatibility level 130 (trace flag 2371 would make it dynamic). 500 for "
        + "a table of 500 rows or fewer.";

    private const string TraceFlagsUnreadableNote =
        "DBCC TRACESTATUS could not be read, so trace flag 2371 is assumed off for the automatic-update "
        + "threshold.";

    private const string AsyncStatisticsNote =
        "AUTO_UPDATE_STATISTICS_ASYNC is ON: a compilation that finds a statistic past its threshold "
        + "compiles with it as it is and queues the update.";

    private const string AutoUpdateOffNote =
        "AUTO_UPDATE_STATISTICS is OFF: statistics change only when a job or a person updates them.";

    private const string DensityVectorUnreadableNote =
        "The density vector could not be read: DBCC SHOW_STATISTICS failed, and 'unavailable' carries SQL "
        + "Server's error.";

    private const string HypotheticalIndexNote =
        "Statistics with origin 'hypothetical_index' belong to hypothetical indexes, which hold statistics but "
        + "no data: the Database Engine Tuning Advisor creates them to weigh an index without building it, and "
        + "one still here is usually left over from a tuning session. Queries compile without them, so the "
        + "optimizer neither estimates from their histograms nor updates them automatically, though UPDATE "
        + "STATISTICS on the table does. DROP INDEX removes them.";

    /// <summary>How the values of a column type are written as text, converted, and checked once converted.</summary>
    private enum KeyFamily { Text, Binary, ExactNumber, ApproximateNumber, Bit, Temporal, Guid }

    /// <summary>The types whose values the histogram lookup converts and compares, by family.</summary>
    private static readonly Dictionary<string, KeyFamily> KeyFamilies = new(StringComparer.OrdinalIgnoreCase)
    {
        ["char"] = KeyFamily.Text, ["varchar"] = KeyFamily.Text, ["nchar"] = KeyFamily.Text, ["nvarchar"] = KeyFamily.Text,
        ["binary"] = KeyFamily.Binary, ["varbinary"] = KeyFamily.Binary,
        ["tinyint"] = KeyFamily.ExactNumber, ["smallint"] = KeyFamily.ExactNumber, ["int"] = KeyFamily.ExactNumber,
        ["bigint"] = KeyFamily.ExactNumber, ["decimal"] = KeyFamily.ExactNumber, ["numeric"] = KeyFamily.ExactNumber,
        ["money"] = KeyFamily.ExactNumber, ["smallmoney"] = KeyFamily.ExactNumber,
        ["float"] = KeyFamily.ApproximateNumber, ["real"] = KeyFamily.ApproximateNumber,
        ["bit"] = KeyFamily.Bit,
        ["date"] = KeyFamily.Temporal, ["datetime"] = KeyFamily.Temporal, ["datetime2"] = KeyFamily.Temporal,
        ["smalldatetime"] = KeyFamily.Temporal, ["datetimeoffset"] = KeyFamily.Temporal, ["time"] = KeyFamily.Temporal,
        ["uniqueidentifier"] = KeyFamily.Guid
    };

    /// <summary>
    /// For each date and time type, a type that holds what a caller can write for it, to tell whether the
    /// conversion kept the value: seconds dropped by smalldatetime, a time of day dropped by date. datetime
    /// is compared at three decimals, the way its values are written, since its 1/300-second steps never
    /// equal a written .003 or .007 at more.
    /// </summary>
    private static readonly Dictionary<string, string> TemporalWideTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        ["date"] = "datetime2(7)", ["smalldatetime"] = "datetime2(7)", ["datetime2"] = "datetime2(7)",
        ["datetime"] = "datetime2(3)", ["datetimeoffset"] = "datetimeoffset(7)", ["time"] = "time(7)"
    };

    /// <summary>A number as SQL Server's exact numeric types read it: a sign, digits and a dot for decimals.</summary>
    private static readonly Regex PlainNumber = new(
        @"^\s*[+-]?(?:[0-9]+(?:\.(?<fraction>[0-9]*))?|\.(?<fraction>[0-9]+))\s*$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The numbers 1 to 200, from nothing a login needs permission on.</summary>
    private const string TallyTo200 =
        "(SELECT TOP (200) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n "
        + "FROM (VALUES (0), (0), (0), (0), (0), (0), (0), (0), (0), (0)) a (x) "
        + "CROSS JOIN (VALUES (0), (0), (0), (0), (0), (0), (0), (0), (0), (0)) b (x) "
        + "CROSS JOIN (VALUES (0), (0)) c (x)) tally";

    /// <summary>A collation name as sys.columns reports it, checked before it is written into a statement.</summary>
    private static readonly Regex CollationPattern = new(@"^[A-Za-z0-9_]+$", RegexOptions.Compiled);

    /// <param name="Kind">"table" or "view".</param>
    private sealed record TableRef(int ObjectId, string Schema, string Name, string Kind);

    private sealed record StatisticsSettings(int CompatibilityLevel, bool AutoCreate, bool AutoUpdate, bool AutoUpdateAsync);

    private sealed record HistogramStep(
        int Step, object? Key, string? KeyType, object RangeRows, object EqualRows, long DistinctRangeRows,
        object AverageRangeRows, int? ComparedToValue);

    /// <summary>
    /// How a value the caller wrote meets the histogram of one statistic, in SQL Server's own terms: the value
    /// converted to the type of the statistic's first column, and every key converted the same way, both in
    /// that column's collation. All of it is composed from the catalog, never from the caller, whose value
    /// travels only as the parameter @value.
    /// </summary>
    /// <param name="Family">How values of the type are written and checked.</param>
    /// <param name="BaseType">The column's system type, as TYPE_NAME gives it.</param>
    /// <param name="Declaration">The column's type as a CREATE TABLE would write it.</param>
    /// <param name="Scale">The column's scale, which bounds the decimals of an exact number.</param>
    /// <param name="Typed">The conversion of @value to the column's type.</param>
    /// <param name="Key">A histogram key, h.range_high_key, converted for comparison with the value.</param>
    /// <param name="Unchanged">
    /// A condition on the converted value, v.typed, that holds when the conversion kept the value written;
    /// null where <see cref="KeepsValue"/> decides instead.
    /// </param>
    /// <param name="Echo">v.typed as a type sql_variant can hold, to read the converted value back.</param>
    /// <param name="PrefixBytes">
    /// For the (max) types, whose keys SQL Server cuts short, how many bytes of a value it keeps; 0 for the rest.
    /// </param>
    private sealed record KeyComparison(
        KeyFamily Family, string BaseType, string Declaration, byte Scale, string Typed, string Key,
        string? Unchanged, string Echo, int PrefixBytes);

    /// <summary>
    /// The statistics of one table or indexed view; with <paramref name="statistic"/>, also its histogram
    /// and density vector; with <paramref name="value"/>, where that value falls in the histogram.
    /// </summary>
    public string GetTableStatistics(string table, string? schema, string? statistic, string? value)
    {
        ValidateIdentifier(table, nameof(table));
        if (!string.IsNullOrWhiteSpace(schema)) ValidateIdentifier(schema, nameof(schema));

        if (value is not null && statistic is null)
            throw new ToolInputException(
                "'value' needs 'statistic': a value is looked up in the histogram of one statistic.",
                "Call without either to list the statistics, then pass one of their names as 'statistic' "
                + "together with 'value'.",
                new { table, statistic = "IX_Price_ReferenceDate", value = "2026-11-27" });

        using var conn = OpenConnection();
        var target = ResolveTableOrView(conn, table, schema);
        var settings = ReadStatisticsSettings(conn);
        var unavailable = new List<UnavailableSection>();
        var missing = new List<string?>();

        // Below compatibility level 130 the threshold is fixed unless trace flag 2371 is on, so only
        // then is it worth asking for the trace flags.
        var dynamicThreshold = settings.CompatibilityLevel >= 130;
        var rule = DynamicThresholdRule;
        if (!dynamicThreshold)
        {
            var flags = TryReadGlobalTraceFlags(conn, unavailable);
            if (flags is null) missing.Add(TraceFlagsUnreadableNote);
            dynamicThreshold = flags?.Contains(2371) == true;
            rule = dynamicThreshold ? TraceFlag2371Rule : FixedThresholdRule;
        }

        var tableRows = ReadTableRows(conn, target.ObjectId);
        var statistics = ReadStatistics(conn, target.ObjectId, settings, dynamicThreshold);

        // check_permissions helps only a login that lacks SELECT on the database. For one that has it,
        // whatever hides the contents sits on the table itself, and the other notes come from DBCC: neither
        // is anything check_permissions reports.
        var permissionsCanHelp = false;
        var hidden = statistics.Count(s => s["contents_visible"] is false);
        if (hidden > 0)
        {
            var selectOnDatabase = ProbeAccess(conn).SelectOnDatabase;
            permissionsCanHelp = !selectOnDatabase;
            missing.Add(HiddenContentsNote(hidden, statistics.Count, selectOnDatabase));
        }

        var result = new Dictionary<string, object?>
        {
            ["table"] = new { schema = target.Schema, name = target.Name, row_count = tableRows },
            ["database"] = new
            {
                compatibility_level = settings.CompatibilityLevel,
                auto_create_statistics = settings.AutoCreate,
                auto_update_statistics = settings.AutoUpdate,
                auto_update_statistics_async = settings.AutoUpdateAsync
            },
            ["auto_update_rule"] = rule,
            ["statistics"] = statistics
        };

        if (statistic is not null)
        {
            var chosen = FindStatistic(statistics, statistic, $"[{target.Schema}].[{target.Name}]");
            Dictionary<string, object?>? histogram = null;
            Dictionary<string, object?>? lookup = null;

            // Hidden contents are already announced above; an empty histogram would only repeat it wrongly.
            if (chosen["contents_visible"] is true)
            {
                (histogram, lookup) = ReadHistogram(conn, target, chosen, value, tableRows, unavailable);
                if (histogram["density_vector"] is null) missing.Add(DensityVectorUnreadableNote);
            }

            result["histogram"] = histogram;
            if (value is not null) result["value_lookup"] = lookup;
        }

        var notes = StatisticsPolicyNotes(settings.AutoUpdate, settings.AutoUpdateAsync).ToList();
        if (statistics.Any(s => s["origin"] is "hypothetical_index")) notes.Add(HypotheticalIndexNote);
        if (notes.Count > 0) result["notes"] = notes;

        var visibility = Visibility(missing, permissionsCanHelp);
        if (unavailable.Count > 0) visibility["unavailable"] = unavailable;
        result["visibility"] = visibility;

        return JsonSerializer.Serialize(result);
    }

    /// <summary>
    /// The one table or view a caller named. Several matches across schemas fail rather than merge, and
    /// none fails saying whether the object is missing or hidden, as far as the permissions tell.
    /// </summary>
    /// <remarks>
    /// Only VIEW DEFINITION shows every table and view. SELECT on the database shows them too, except one
    /// that a DENY on it or on its schema takes away, so for such a login a missing name may still exist.
    /// </remarks>
    private TableRef ResolveTableOrView(SqlConnection conn, string table, string? schema)
    {
        var matches = FindTablesAndViews(conn, table, schema);
        if (matches.Count == 1) return matches[0];

        if (matches.Count > 1)
            throw InSeveralSchemas(table, "table", matches.ConvertAll(m => (m.Schema, m.Kind)));

        if (schema is not null && CatalogViewSchemas.Contains(schema))
            throw new ToolInputException(
                $"This tool covers user tables and views, not the system views of '{schema}'.",
                "query_table reads them; with top 1 and no 'columns' it shows the columns they have.",
                null);

        var where = schema is null ? "" : $" in schema '{schema}'";
        var elsewhere = schema is null ? [] : FindTablesAndViews(conn, table, schema: null);
        if (elsewhere.Count > 0)
            throw new ToolInputException(
                $"No table or view named '{table}'{where} is visible to this login, but the name exists in "
                + $"{string.Join(", ", elsewhere.Select(m => $"{m.Schema} ({m.Kind})"))}.",
                "Repeat the call with the schema that holds it.",
                new { table, schema = elsewhere[0].Schema });

        var probe = ProbeAccess(conn);
        throw new ToolInputException(
            $"No table or view named '{table}'{where} is visible to this login.",
            probe.ViewDefinition
                ? "The login can see every table and view, so this one does not exist. list_tables lists the ones that do."
                : probe.SelectOnDatabase
                    ? "Either it does not exist, or a DENY on it or on its schema hides it: the login can SELECT "
                      + "across the database, which shows every table and view but the ones it is denied. "
                      + "list_tables lists what the login can see; check_permissions does not report a DENY on "
                      + "a single object."
                    : "Either it does not exist, or the login holds no permission on it and SQL Server hides it "
                      + "without an error. list_tables lists what the login can see; " + CheckPermissionsHint,
            null);
    }

    /// <summary>The tables and views of that name the login can see, in one schema or, with none given, in all.</summary>
    private List<TableRef> FindTablesAndViews(SqlConnection conn, string table, string? schema)
    {
        using var cmd = CreateCommand(conn, """
            SELECT o.object_id, s.name, o.name, CASE o.type WHEN 'U' THEN 'table' ELSE 'view' END
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE o.name = @table
              AND (@schema IS NULL OR s.name = @schema)
              AND o.type IN ('U', 'V')
            ORDER BY s.name;
            """);
        cmd.Parameters.AddWithValue("@table", table);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);

        var matches = new List<TableRef>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            matches.Add(new TableRef(reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetString(3)));
        return matches;
    }

    /// <summary>The schemas of SQL Server's own views, which sys.objects leaves out.</summary>
    private static readonly HashSet<string> CatalogViewSchemas = new(StringComparer.OrdinalIgnoreCase) { "sys", "INFORMATION_SCHEMA" };

    /// <summary>
    /// The refusal of a name that several schemas hold. It names each schema with what it holds there, so the call
    /// can be repeated without another listing.
    /// </summary>
    private static ToolInputException InSeveralSchemas(string name, string parameter, List<(string Schema, string Kind)> found) =>
        new($"'{name}' exists in more than one schema: {string.Join(", ", found.Select(f => $"{f.Schema} ({f.Kind})"))}.",
            "Repeat the call with one of them in 'schema'.",
            new Dictionary<string, string> { [parameter] = name, ["schema"] = found[0].Schema });

    private StatisticsSettings ReadStatisticsSettings(SqlConnection conn)
    {
        using var cmd = CreateCommand(conn, """
            SELECT compatibility_level, is_auto_create_stats_on, is_auto_update_stats_on, is_auto_update_stats_async_on
            FROM sys.databases
            WHERE database_id = DB_ID();
            """);
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return new StatisticsSettings(reader.GetByte(0), reader.GetBoolean(1), reader.GetBoolean(2), reader.GetBoolean(3));
    }

    private long? ReadTableRows(SqlConnection conn, int objectId)
    {
        using var cmd = CreateCommand(conn, """
            SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = @objectId AND p.index_id IN (0, 1);
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);
        var rows = cmd.ExecuteScalar();
        return rows is null or DBNull ? null : Convert.ToInt64(rows, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Every statistic on the object, with what sys.dm_db_stats_properties says of it and the first and
    /// last keys of its histogram.
    /// </summary>
    private List<Dictionary<string, object?>> ReadStatistics(
        SqlConnection conn, int objectId, StatisticsSettings settings, bool dynamicThreshold)
    {
        // persisted_sample_percent arrived with SQL Server 2017 CU1, after the 2017 floor itself.
        bool hasPersistedSample;
        using (var check = CreateCommand(conn, """
            SELECT COUNT(*) FROM sys.all_columns
            WHERE object_id = OBJECT_ID('sys.dm_db_stats_properties') AND name = 'persisted_sample_percent';
            """))
            hasPersistedSample = Convert.ToInt32(check.ExecuteScalar(), CultureInfo.InvariantCulture) > 0;

        var persisted = hasPersistedSample ? "sp.persisted_sample_percent" : "CAST(NULL AS float)";

        // The column names go to nvarchar(max) before they are joined: as sysname, STRING_AGG would stop at
        // 4,000 characters, which 32 long names pass, and fail the whole listing.
        using var cmd = CreateCommand(conn, $"""
            SELECT s.stats_id,
                   s.name,
                   CASE WHEN s.auto_created = 1 THEN 'auto_created'
                        WHEN s.user_created = 1 THEN 'user_created'
                        WHEN i.is_hypothetical = 1 THEN 'hypothetical_index'
                        WHEN i.index_id IS NOT NULL THEN 'index'
                        ELSE 'other' END AS origin,
                   (SELECT STRING_AGG(CAST(c.name AS nvarchar(max)), ', ') WITHIN GROUP (ORDER BY sc.stats_column_id)
                      FROM sys.stats_columns sc
                      JOIN sys.columns c ON c.object_id = sc.object_id AND c.column_id = sc.column_id
                     WHERE sc.object_id = s.object_id AND sc.stats_id = s.stats_id) AS columns,
                   s.filter_definition,
                   s.no_recompute,
                   s.is_incremental,
                   sp.stats_id AS visible_stats_id,
                   sp.last_updated,
                   sp.rows,
                   sp.rows_sampled,
                   sp.steps,
                   sp.unfiltered_rows,
                   sp.modification_counter,
                   {persisted} AS persisted_sample_percent,
                   lo.range_high_key AS histogram_low,
                   hi.range_high_key AS histogram_high,
                   CAST(SQL_VARIANT_PROPERTY(hi.range_high_key, 'BaseType') AS nvarchar(128)) AS key_type
            FROM sys.stats s
            LEFT JOIN sys.indexes i ON i.object_id = s.object_id AND i.index_id = s.stats_id
            OUTER APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) sp
            OUTER APPLY (SELECT TOP (1) h.range_high_key
                         FROM sys.dm_db_stats_histogram(s.object_id, s.stats_id) h
                         WHERE h.range_high_key IS NOT NULL
                         ORDER BY h.step_number) lo
            OUTER APPLY (SELECT TOP (1) h.range_high_key
                         FROM sys.dm_db_stats_histogram(s.object_id, s.stats_id) h
                         ORDER BY h.step_number DESC) hi
            WHERE s.object_id = @objectId
            ORDER BY s.stats_id;
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);

        var statistics = new List<Dictionary<string, object?>>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var visible = !reader.IsDBNull(reader.GetOrdinal("visible_stats_id"));
            var noRecompute = reader.GetBoolean(reader.GetOrdinal("no_recompute"));
            var incremental = reader.GetBoolean(reader.GetOrdinal("is_incremental"));
            var rows = GetNullable(reader, "rows") as long?;
            var rowsSampled = GetNullable(reader, "rows_sampled") as long?;
            var unfilteredRows = GetNullable(reader, "unfiltered_rows") as long?;
            var modifications = GetNullable(reader, "modification_counter") as long?;
            var keyType = GetNullable(reader, "key_type") as string;
            var lastUpdated = GetNullable(reader, "last_updated");
            var origin = reader.GetString(reader.GetOrdinal("origin"));

            // Incremental statistics are updated partition by partition, against thresholds this
            // table-level figure does not describe, so none is claimed for them. Nor for a statistic that
            // was never built (an index created on an empty table): it reports no rows to measure from.
            long? threshold = visible && !incremental && lastUpdated is not null
                ? AutoUpdateThreshold(unfilteredRows ?? rows ?? 0, dynamicThreshold)
                : null;
            var (remaining, due) = AutoUpdateCountdown(
                threshold, modifications, settings.AutoUpdate, noRecompute, hypothetical: origin == "hypothetical_index");

            statistics.Add(new Dictionary<string, object?>
            {
                ["name"] = reader.GetString(reader.GetOrdinal("name")),
                ["stats_id"] = reader.GetInt32(reader.GetOrdinal("stats_id")),
                ["origin"] = origin,
                ["columns"] = GetNullable(reader, "columns"),
                ["filter_definition"] = GetNullable(reader, "filter_definition"),
                ["no_recompute"] = noRecompute,
                ["is_incremental"] = incremental,
                ["contents_visible"] = visible,
                // Null for a visible statistic that was never built, such as an index created on an empty table.
                ["last_updated"] = lastUpdated,
                ["rows"] = rows,
                ["rows_sampled"] = rowsSampled,
                ["sample_percent"] = rows is > 0 && rowsSampled is not null
                    ? Math.Round(100.0 * rowsSampled.Value / rows.Value, 2)
                    : null,
                ["steps"] = GetNullable(reader, "steps"),
                ["unfiltered_rows"] = unfilteredRows,
                ["modification_counter"] = modifications,
                ["persisted_sample_percent"] = GetNullable(reader, "persisted_sample_percent"),
                ["histogram_low"] = FormatHistogramKey(ReadKey(reader, reader.GetOrdinal("histogram_low")), keyType),
                ["histogram_high"] = FormatHistogramKey(ReadKey(reader, reader.GetOrdinal("histogram_high")), keyType),
                ["auto_update_threshold"] = threshold,
                ["modifications_until_auto_update"] = remaining,
                ["auto_update_due"] = due
            });
        }

        return statistics;
    }

    /// <summary>
    /// The modification count at which a statistic is due for an automatic update, by the documented rule:
    /// 500 when the table had 500 rows or fewer; otherwise 500 + 20% of the rows, or, with the dynamic
    /// threshold (compatibility level 130 and later, or trace flag 2371), the smaller of that and
    /// SQRT(1000 * rows). SQL Server updates once the modifications reach the whole part of that figure:
    /// at 4,472 for 20,000 rows, whose dynamic threshold is 4,472.1.
    /// </summary>
    internal static long AutoUpdateThreshold(long rows, bool dynamic)
    {
        if (rows <= 500) return 500;

        var proportional = 500 + rows / 5.0;
        var threshold = dynamic ? Math.Min(proportional, Math.Sqrt(1000.0 * rows)) : proportional;
        return (long)Math.Floor(threshold);
    }

    /// <summary>
    /// How many modifications a statistic has left before it is due for an automatic update, and whether it
    /// already is: due, the next compilation that loads it updates it, or with asynchronous updates queues
    /// the update. Where no automatic update can come (NORECOMPUTE, AUTO_UPDATE_STATISTICS OFF, or the
    /// statistic of a hypothetical index, which no compilation loads), nothing is counted down and the
    /// statistic is never due.
    /// </summary>
    internal static (long? Remaining, bool? Due) AutoUpdateCountdown(
        long? threshold, long? modifications, bool autoUpdate, bool noRecompute, bool hypothetical)
    {
        if (threshold is null || modifications is null) return (null, null);
        if (!autoUpdate || noRecompute || hypothetical) return (null, false);
        return (Math.Max(0, threshold.Value - modifications.Value), modifications.Value >= threshold.Value);
    }

    /// <summary>
    /// What the database's automatic-update options mean for its statistics. AUTO_UPDATE_STATISTICS_ASYNC
    /// only changes how an automatic update runs, so with automatic updates off it has nothing to act on.
    /// </summary>
    internal static IEnumerable<string> StatisticsPolicyNotes(bool autoUpdate, bool autoUpdateAsync)
    {
        if (!autoUpdate)
            yield return autoUpdateAsync
                ? AutoUpdateOffNote + " AUTO_UPDATE_STATISTICS_ASYNC is ON, but has nothing to act on while it is."
                : AutoUpdateOffNote;
        else if (autoUpdateAsync)
            yield return AsyncStatisticsNote;
    }

    /// <summary>
    /// Why some statistics have their contents hidden, and what would show them. A login that can SELECT
    /// across the database already holds what a grant would give, so for it the cause is on the table
    /// itself, where check_permissions does not look.
    /// </summary>
    private static string HiddenContentsNote(int hidden, int total, bool selectOnDatabase) =>
        $"{hidden} of the {total} statistics have their contents hidden: SQL Server shows them only to a login "
        + "that can SELECT every column they cover and the columns of their filter, and hides them all the same "
        + "behind a row-level security policy on the table or a masked column the login cannot UNMASK. "
        + (selectOnDatabase
            ? "This login can SELECT across the database, so a DENY on the table, on its schema or on those "
              + "columns is the other cause; check_permissions reports none of these."
            : "SELECT on the table, or db_datareader, gives access.");

    /// <summary>
    /// The statistic a caller named: the one of that exact name, or else the only one whose name differs
    /// from it in case alone. Under a case-sensitive collation several can, and then none is guessed.
    /// </summary>
    /// <param name="table">The table, as [schema].[name], for the error message.</param>
    internal static Dictionary<string, object?> FindStatistic(
        List<Dictionary<string, object?>> statistics, string statistic, string table)
    {
        var exact = statistics.FirstOrDefault(s => string.Equals((string)s["name"]!, statistic, StringComparison.Ordinal));
        if (exact is not null) return exact;

        var loose = statistics.Where(s => string.Equals((string)s["name"]!, statistic, StringComparison.OrdinalIgnoreCase)).ToList();
        if (loose.Count == 1) return loose[0];

        if (loose.Count > 1)
        {
            var alike = loose.Select(s => (string)s["name"]!).ToList();
            throw new ToolInputException(
                $"{table} has no statistic named exactly '{statistic}', but {alike.Count} whose names differ from it "
                + $"only in case: {string.Join(", ", alike)}.",
                "The database's collation tells them apart by case, so pass the name exactly as listed.",
                new { statistic = alike[0] });
        }

        var names = statistics.Select(s => (string)s["name"]!).ToList();
        throw new ToolInputException(
            $"{table} has no statistic named '{statistic}'.",
            names.Count == 0
                ? "The table has no statistics at all."
                : $"Its statistics are: {string.Join(", ", names)}.",
            names.Count == 0 ? null : new { statistic = names[0] });
    }

    /// <summary>
    /// The histogram and density vector of one statistic and, when a value is given, where it falls.
    /// </summary>
    private (Dictionary<string, object?> Histogram, Dictionary<string, object?>? Lookup) ReadHistogram(
        SqlConnection conn, TableRef target, Dictionary<string, object?> chosen, string? value, long? tableRows,
        List<UnavailableSection> unavailable)
    {
        var statsId = (int)chosen["stats_id"]!;
        var statisticName = (string)chosen["name"]!;

        string? leadingColumn = null, baseType = null, collation = null, declaration = null;
        byte scale = 0;
        using (var cmd = CreateCommand(conn, """
            SELECT TOP (1) c.name, TYPE_NAME(c.system_type_id), c.max_length, c.precision, c.scale, c.collation_name
            FROM sys.stats_columns sc
            JOIN sys.columns c ON c.object_id = sc.object_id AND c.column_id = sc.column_id
            WHERE sc.object_id = @objectId AND sc.stats_id = @statsId
            ORDER BY sc.stats_column_id;
            """))
        {
            cmd.Parameters.AddWithValue("@objectId", target.ObjectId);
            cmd.Parameters.AddWithValue("@statsId", statsId);
            using var reader = cmd.ExecuteReader();
            if (reader.Read())
            {
                leadingColumn = reader.GetString(0);
                baseType = reader.IsDBNull(1) ? null : reader.GetString(1);
                scale = reader.GetByte(4);
                collation = reader.IsDBNull(5) ? null : reader.GetString(5);
                if (baseType is not null)
                    declaration = SqlTypeFormatter.Format(baseType, reader.GetInt16(2), reader.GetByte(3), scale);
            }
        }

        KeyComparison? comparison = null;
        if (value is not null)
        {
            comparison = baseType is null || declaration is null ? null : CompareAs(baseType, declaration, scale, collation);
            if (comparison is null)
                throw new ToolInputException(
                    $"A value cannot be looked up in this histogram: its first column{(leadingColumn is null ? "" : $", {leadingColumn},")} "
                    + $"is of type {baseType ?? "unknown"}, which this tool does not compare.",
                    "Call without 'value' to read the histogram steps themselves.",
                    null);
            ConvertValue(conn, value, comparison, ConversionUse.Histogram(leadingColumn));
        }

        var steps = ReadHistogramSteps(conn, target.ObjectId, statsId, value, comparison);
        // sys.dm_db_stats_histogram returns no row for a histogram whose only step is NULL, the one a
        // statistic gets when every row it saw had NULL in its first column; sys.dm_db_stats_properties
        // counts that step, and DBCC SHOW_STATISTICS shows it holding all the rows. It is put back as DBCC
        // shows it, so that the histogram agrees with the listing.
        if (steps.Count == 0 && chosen["steps"] is 1 && chosen["rows"] is long nullRows)
            steps.Add(new HistogramStep(1, null, null, 0.0, (double)nullRows, 0, 1.0, null));
        var lookup = value is null ? null : LocateValue(value, steps, chosen["modification_counter"]);
        var (from, to) = StepWindow(steps, lookup);

        // A filtered statistic's density is measured over the rows its filter keeps, which
        // dm_db_stats_properties reports as its rows; the table's count would multiply it by rows it never saw.
        var densityRows = chosen["filter_definition"] is null ? tableRows : chosen["rows"] as long?;

        var histogram = new Dictionary<string, object?>
        {
            ["statistic"] = statisticName,
            ["leading_column"] = leadingColumn,
            ["type_declaration"] = declaration
        };
        if (KeyTruncationNote(baseType, declaration) is { } truncation) histogram["key_truncation"] = truncation;
        histogram["step_count"] = steps.Count;
        histogram["steps_shown"] = from == 0 && to == steps.Count - 1
            ? "all"
            : $"steps {steps[from].Step} to {steps[to].Step} of {steps.Count}, around the value; call without "
              + "'value' for every step";
        // A histogram runs to 200 steps; as rows of values under one header it costs a third of what
        // the same steps cost as objects.
        histogram["step_columns"] = HistogramStepColumns;
        histogram["steps"] = steps.Skip(from).Take(to - from + 1).Select(s => new object?[]
        {
            s.Step, FormatHistogramKey(s.Key, s.KeyType), RoundEstimate(s.RangeRows), RoundEstimate(s.EqualRows),
            s.DistinctRangeRows, RoundEstimate(s.AverageRangeRows)
        }).ToList();
        histogram["density_vector"] = TryReadDensityVector(conn, target, statisticName, densityRows, unavailable);

        return (histogram, lookup);
    }

    private static readonly string[] HistogramStepColumns =
        ["step", "range_high_key", "range_rows", "equal_rows", "distinct_range_rows", "average_range_rows"];

    /// <summary>
    /// What SQL Server keeps of a (max) value as a histogram key: 200 bytes of varchar(max) and
    /// varbinary(max), 200 characters of nvarchar(max). Null for every other type, whose keys are whole.
    /// </summary>
    private static string? KeyTruncationNote(string? baseType, string? declaration)
    {
        if (baseType is null || declaration is null || !declaration.EndsWith("(max)", StringComparison.OrdinalIgnoreCase))
            return null;

        var kept = baseType.Equals("nvarchar", StringComparison.OrdinalIgnoreCase) ? "200 characters" : "200 bytes";
        return $"SQL Server keeps only the first {kept} of a {declaration} value as a histogram key, so a key can "
               + $"stand for longer values that begin with it; a value is looked up by its first {kept} as well.";
    }

    /// <summary>
    /// Which steps to return: every one without a value; with one, the few around where it fell, since the
    /// lookup already says what the histogram holds for it.
    /// </summary>
    private static (int From, int To) StepWindow(List<HistogramStep> steps, Dictionary<string, object?>? lookup)
    {
        const int around = 3;
        var all = (0, steps.Count - 1);
        if (lookup is null || steps.Count == 0) return all;

        var index = lookup["position"] switch
        {
            "on_step" or "inside_step" => steps.FindIndex(s => s.Step == (int)lookup["step"]!),
            "above_last_step" => steps.Count - 1,
            "below_first_step" => steps.FindIndex(s => s.Key is not null),
            _ => -1
        };
        if (index < 0) return all;

        return (Math.Max(0, index - around), Math.Min(steps.Count - 1, index + around));
    }

    /// <summary>
    /// The histogram's row counts are estimates stored as real, whose last digits are noise
    /// (128.15642 rows); two decimals keep everything a reader can use.
    /// </summary>
    private static object RoundEstimate(object value) =>
        value is float or double ? Math.Round(Convert.ToDouble(value, CultureInfo.InvariantCulture), 2) : value;

    /// <summary>
    /// The comparison for a statistic whose first column is of the given type, or null for a type this tool
    /// does not compare, such as sql_variant or the CLR types.
    /// </summary>
    private static KeyComparison? CompareAs(string baseType, string declaration, byte scale, string? collation)
    {
        if (!KeyFamilies.TryGetValue(baseType, out var family)) return null;

        var max = declaration.EndsWith("(max)", StringComparison.OrdinalIgnoreCase);
        var typed = $"TRY_CONVERT({declaration}, @value)";
        var key = $"CAST(h.range_high_key AS {declaration})";
        string? unchanged = null;
        var echo = "v.typed";
        var prefixBytes = 0;

        switch (family)
        {
            case KeyFamily.Text:
                // The collation goes on while the value is still Unicode, so that the conversion to varchar
                // takes the column's code page: under the database's, the characters it lacks become '?'.
                // A key cast straight from sql_variant to varchar loses them the same way, so it goes through
                // nvarchar first. Converted back, the value must be what the caller wrote: one cut to the
                // column's length, or stripped of characters, is a value no row can hold.
                var collate = collation is not null && CollationPattern.IsMatch(collation) ? $" COLLATE {collation}" : "";
                var unicode = baseType.StartsWith("n", StringComparison.OrdinalIgnoreCase);
                typed = $"TRY_CONVERT({declaration}, @value{collate})";
                key = $"CAST(CAST(h.range_high_key AS nvarchar(max)){collate} AS {declaration})";
                unchanged = "CAST(v.typed AS nvarchar(max)) COLLATE Latin1_General_100_BIN2 = @value COLLATE Latin1_General_100_BIN2";
                if (max)
                {
                    echo = unicode ? "CAST(v.typed AS nvarchar(4000))" : "CAST(v.typed AS varchar(8000))";
                    prefixBytes = unicode ? 400 : 200;
                }
                break;

            case KeyFamily.Binary:
                // Style 1 reads the 0x hexadecimal the histogram shows; without it, the bytes of the text
                // itself would be compared.
                typed = $"TRY_CONVERT({declaration}, @value, 1)";
                unchanged = "CAST(v.typed AS varbinary(max)) = TRY_CONVERT(varbinary(max), @value, 1)";
                if (max)
                {
                    echo = "CAST(v.typed AS varbinary(8000))";
                    prefixBytes = 200;
                }
                break;

            case KeyFamily.Temporal:
                var wide = TemporalWideTypes[baseType];
                unchanged = $"CAST(v.typed AS {wide}) = TRY_CONVERT({wide}, @value)";
                break;
        }

        return new KeyComparison(family, baseType, declaration, scale, typed, key, unchanged, echo, prefixBytes);
    }

    /// <summary>
    /// The converted value as a histogram key would hold it: whole, or for a (max) column only the bytes SQL
    /// Server keeps of a key, cut where LEFT cuts characters so that none is split.
    /// </summary>
    private static string Prefixed(KeyComparison comparison, string value) => comparison.PrefixBytes switch
    {
        0 => value,
        var bytes when comparison.Family == KeyFamily.Binary => $"SUBSTRING({value}, 1, {bytes})",
        var bytes => $"LEFT({value}, (SELECT MAX(n) FROM {TallyTo200} WHERE DATALENGTH(LEFT({value}, n)) <= {bytes}))"
    };

    /// <summary>
    /// What a converted value is for, as the refusals name it: a histogram lookup, or a procedure parameter.
    /// </summary>
    /// <param name="Value">How the value is named where it is blank.</param>
    /// <param name="Subject">Whose type the value is converted to.</param>
    /// <param name="Consequence">What a changed value would lead to.</param>
    /// <param name="CannotHold">The sentence that says a text or binary value cannot be held as written.</param>
    /// <param name="Collation">The collation that decides which characters text keeps.</param>
    /// <param name="Instead">What passing the converted value instead would do.</param>
    /// <param name="ShownAs">Where the caller sees values written the way the type reads them, or null where nowhere.</param>
    private sealed record ConversionUse(
        string Value, string Subject, string Consequence, string CannotHold, string Collation, string Instead,
        string? ShownAs)
    {
        public static ConversionUse Histogram(string? column) => new(
            "'value'",
            column is null ? "its first column" : $"column {column}",
            "the histogram would be searched for another value",
            "No row can hold it as written",
            "the column's collation",
            "look up what it holds instead",
            "the histogram shows its keys");

        public static ConversionUse Parameter(string name) => new(
            $"The value of {name}",
            $"parameter {name}",
            "the plan would be compiled for another value",
            "The parameter cannot hold it as written",
            "the database's collation",
            "compile for what it holds instead",
            null);
    }

    /// <summary>
    /// Converts the caller's value to the column's or the parameter's type, returns it as SQL Server read it,
    /// and refuses one that does not convert or that the conversion changes: text cut to the type's length or
    /// stripped of characters its code page lacks, a number rounded to the type's scale, a time moved to the
    /// minute. Looked up, or compiled for, the changed value would answer for another one.
    /// </summary>
    private object? ConvertValue(SqlConnection conn, string value, KeyComparison comparison, ConversionUse use)
    {
        var where = use.Subject;

        // Only text holds a blank, as the empty string that spaces compare equal to. SQL Server reads a
        // blank as 0 for numbers and bit, and as 1900-01-01 for dates and times, rather than refuse it.
        if (string.IsNullOrWhiteSpace(value) && comparison.Family != KeyFamily.Text)
            throw new ToolInputException(
                $"{use.Value} is blank, and {comparison.Declaration}, the type of {where}, has no blank value.",
                ConversionHint(comparison, use),
                null);

        // DATEFORMAT ymd keeps an ISO date such as 2026-11-27 from being read as year-day-month under
        // languages that default to dmy, which datetime and smalldatetime would otherwise honour.
        using var cmd = CreateCommand(conn, $"""
            SET DATEFORMAT ymd;
            SELECT CAST({comparison.Echo} AS sql_variant) AS typed,
                   CASE WHEN {comparison.Unchanged ?? "1 = 1"} THEN 1 ELSE 0 END AS unchanged
            FROM (SELECT {comparison.Typed} AS typed) v;
            """);
        cmd.Parameters.Add(ValueParameter(value));

        object? typed;
        bool unchanged;
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            typed = ReadKey(reader, 0);
            unchanged = reader.GetInt32(1) == 1;
        }

        if (typed is null)
            throw new ToolInputException(
                $"'{value}' cannot be converted to {comparison.Declaration}, the type of {where}.",
                ConversionHint(comparison, use),
                null);

        if (unchanged && KeepsValue(comparison, value)) return typed;

        var converted = FormatHistogramKey(typed, comparison.BaseType) ?? "";
        throw new ToolInputException(
            $"'{value}' changes when converted to {comparison.Declaration}, the type of {where}: SQL Server reads "
            + $"it as '{Shorten(converted)}', so {use.Consequence}.",
            ChangeHint(comparison, converted, use),
            null);
    }

    /// <summary>
    /// The checks SQL Server cannot make by comparing: that a number is written plainly, with no more
    /// decimals than the type keeps (money reads '12,50' as 1250, and a decimal(38, s) leaves no wider
    /// decimal to compare with); that a bit is 0 or 1, since every other number reads as 1; that a
    /// uniqueidentifier ends where its 36 characters do, since SQL Server ignores what follows them.
    /// </summary>
    private static bool KeepsValue(KeyComparison comparison, string value)
    {
        var text = value.Trim();
        return comparison.Family switch
        {
            KeyFamily.ExactNumber => PlainNumber.Match(text) is { Success: true } number
                                     && number.Groups["fraction"].Value.TrimEnd('0').Length <= comparison.Scale,
            KeyFamily.Bit => text is "0" or "1"
                             || text.Equals("true", StringComparison.OrdinalIgnoreCase)
                             || text.Equals("false", StringComparison.OrdinalIgnoreCase),
            KeyFamily.Guid => Guid.TryParseExact(text, "D", out _) || Guid.TryParseExact(text, "B", out _),
            _ => true
        };
    }

    private static string ConversionHint(KeyComparison comparison, ConversionUse use) => comparison.Family switch
    {
        KeyFamily.Binary =>
            "Write binary values in hexadecimal with the 0x prefix"
            + (use.ShownAs is null ? "" : $", the way {use.ShownAs}") + ", such as '0xAB01'.",
        KeyFamily.Temporal =>
            "Write dates and times in ISO 8601, such as '2026-11-27' or '2026-11-27T14:30:00'.",
        KeyFamily.ExactNumber or KeyFamily.ApproximateNumber =>
            "Write numbers with a dot for decimals and no thousands separator, such as '1234.5'.",
        KeyFamily.Bit => "Write a bit as 0 or 1.",
        KeyFamily.Guid =>
            "Write a uniqueidentifier as 32 hexadecimal digits in groups of 8-4-4-4-12, such as "
            + "'6F9619FF-8B86-D011-B42D-00C04FC964FF'.",
        _ => use.ShownAs is null ? $"Write a value {comparison.Declaration} can hold." : $"Write the value the way {use.ShownAs}."
    };

    private static string ChangeHint(KeyComparison comparison, string converted, ConversionUse use) => comparison.Family switch
    {
        KeyFamily.Text =>
            $"{use.CannotHold}: it is longer than {comparison.Declaration} allows, or has characters "
            + $"{use.Collation} cannot store.",
        KeyFamily.Binary => $"{use.CannotHold}: it is longer than {comparison.Declaration} allows.",
        KeyFamily.ExactNumber =>
            "Write numbers with digits and a dot for decimals, without thousands separators or a currency sign, and "
            + (comparison.Scale == 0 ? "with no decimal places" : $"with at most {comparison.Scale} decimal places")
            + $", all that {comparison.Declaration} keeps.",
        KeyFamily.Bit => "Write a bit as 0 or 1: SQL Server reads every other number as 1.",
        KeyFamily.Guid =>
            "Write the 36 characters of the uniqueidentifier and nothing after them, which SQL Server ignores.",
        _ => $"{comparison.Declaration} cannot hold the value as written; to {use.Instead}, pass "
             + $"'{Shorten(converted)}'."
    };

    private static string Shorten(string text) => text.Length <= 100 ? text : text[..100] + "...";

    /// <summary>
    /// The caller's value as nvarchar(max): a fixed size would cut a longer value without a word, and the
    /// conversion would then be checked against the cut one.
    /// </summary>
    private static SqlParameter ValueParameter(string value) =>
        new("@value", SqlDbType.NVarChar, -1) { Value = value };

    /// <summary>
    /// Every step of the histogram; with a value, each step also says how its key compares with the value:
    /// 0 equal, 1 above, -1 below.
    /// </summary>
    private List<HistogramStep> ReadHistogramSteps(
        SqlConnection conn, int objectId, int statsId, string? value, KeyComparison? comparison)
    {
        if (value is null) comparison = null;
        var prelude = comparison is null ? "" : "SET DATEFORMAT ymd;";
        var converted = comparison is null
            ? ""
            : $"CROSS JOIN (SELECT {Prefixed(comparison, "t.typed")} AS typed FROM (SELECT {comparison.Typed} AS typed) t) v";
        var compared = comparison is null
            ? "CAST(NULL AS int)"
            : $"""
              CASE WHEN h.range_high_key IS NULL THEN NULL
                   WHEN {comparison.Key} = v.typed THEN 0
                   WHEN {comparison.Key} > v.typed THEN 1
                   ELSE -1 END
              """;

        using var cmd = CreateCommand(conn, $"""
            {prelude}
            SELECT h.step_number,
                   h.range_high_key,
                   CAST(SQL_VARIANT_PROPERTY(h.range_high_key, 'BaseType') AS nvarchar(128)) AS key_type,
                   h.range_rows,
                   h.equal_rows,
                   h.distinct_range_rows,
                   h.average_range_rows,
                   {compared} AS compared_to_value
            FROM sys.dm_db_stats_histogram(@objectId, @statsId) h
            {converted}
            ORDER BY h.step_number;
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);
        cmd.Parameters.AddWithValue("@statsId", statsId);
        if (comparison is not null) cmd.Parameters.Add(ValueParameter(value!));

        var steps = new List<HistogramStep>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            steps.Add(new HistogramStep(
                reader.GetInt32(0),
                ReadKey(reader, 1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetValue(3),
                reader.GetValue(4),
                Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture),
                reader.GetValue(6),
                reader.IsDBNull(7) ? null : reader.GetInt32(7)));
        }

        return steps;
    }

    /// <summary>
    /// Where a value falls among the histogram steps, read from the comparisons SQL Server made in the
    /// column's own type and collation, so that the answer never depends on how .NET would order it.
    /// </summary>
    private static Dictionary<string, object?> LocateValue(string value, List<HistogramStep> steps, object? modifications)
    {
        var keyed = steps.Where(s => s.ComparedToValue is not null).ToList();
        if (keyed.Count == 0)
            return new Dictionary<string, object?>
            {
                ["value"] = value,
                ["position"] = "no_histogram",
                ["explanation"] = "The statistic has no histogram steps with a value, so the histogram holds no "
                                  + "information about any value."
            };

        var first = keyed[0];
        var last = keyed[^1];
        var at = keyed.FirstOrDefault(s => s.ComparedToValue >= 0);

        if (at is null)
            return new Dictionary<string, object?>
            {
                ["value"] = value,
                ["position"] = "above_last_step",
                ["histogram_high"] = FormatHistogramKey(last.Key, last.KeyType),
                ["modification_counter"] = modifications,
                ["explanation"] = $"The value is above the last step ({FormatHistogramKey(last.Key, last.KeyType)}), "
                                  + "so the histogram holds no information about it. Rows changed since the statistic "
                                  + "was last updated are counted only in modification_counter."
            };

        if (at.ComparedToValue == 0)
            return new Dictionary<string, object?>
            {
                ["value"] = value,
                ["position"] = "on_step",
                ["step"] = at.Step,
                ["equal_rows"] = RoundEstimate(at.EqualRows),
                ["explanation"] = $"The value is the upper bound of step {at.Step}: the histogram records "
                                  + $"{FormatNumber(at.EqualRows)} rows equal to it."
            };

        if (ReferenceEquals(at, first))
            return new Dictionary<string, object?>
            {
                ["value"] = value,
                ["position"] = "below_first_step",
                ["histogram_low"] = FormatHistogramKey(first.Key, first.KeyType),
                ["explanation"] = $"The value is below the first step ({FormatHistogramKey(first.Key, first.KeyType)}), "
                                  + "so the histogram holds no information about it."
            };

        var previous = keyed[keyed.IndexOf(at) - 1];
        return new Dictionary<string, object?>
        {
            ["value"] = value,
            ["position"] = "inside_step",
            ["step"] = at.Step,
            ["range_low_exclusive"] = FormatHistogramKey(previous.Key, previous.KeyType),
            ["range_high_exclusive"] = FormatHistogramKey(at.Key, at.KeyType),
            ["range_rows"] = RoundEstimate(at.RangeRows),
            ["distinct_range_rows"] = at.DistinctRangeRows,
            ["average_range_rows"] = RoundEstimate(at.AverageRangeRows),
            ["explanation"] = $"The value falls between the bounds of steps {previous.Step} and {at.Step}, both "
                              + $"excluded: the histogram counts {FormatNumber(at.RangeRows)} rows over "
                              + $"{at.DistinctRangeRows} distinct values in that range, "
                              + $"{FormatNumber(at.AverageRangeRows)} rows per value."
        };
    }

    /// <summary>
    /// The density vector, through DBCC SHOW_STATISTICS, which is read-only and needs the same permission
    /// as the statistics functions but is not a SELECT. Null, and listed as unavailable, when it fails; an
    /// error that closed the connection fails the call.
    /// </summary>
    /// <param name="rows">
    /// The rows the density was measured over: the table's current row count, or for a filtered statistic
    /// the rows its filter kept when it was last updated.
    /// </param>
    private List<Dictionary<string, object?>>? TryReadDensityVector(
        SqlConnection conn, TableRef target, string statistic, long? rows, List<UnavailableSection> unavailable)
    {
        // Both names come from the catalog; they are quoted all the same, and the table name is a literal.
        var tableLiteral = $"{QuoteName(target.Schema)}.{QuoteName(target.Name)}".Replace("'", "''");
        try
        {
            using var cmd = CreateCommand(conn,
                $"DBCC SHOW_STATISTICS (N'{tableLiteral}', {QuoteName(statistic)}) WITH DENSITY_VECTOR, NO_INFOMSGS;");
            using var reader = cmd.ExecuteReader();
            var vector = new List<Dictionary<string, object?>>();
            while (reader.Read())
            {
                var density = Convert.ToDouble(reader.GetValue(0), CultureInfo.InvariantCulture);
                vector.Add(new Dictionary<string, object?>
                {
                    ["columns"] = reader.IsDBNull(2) ? null : reader.GetString(2),
                    ["all_density"] = density,
                    ["average_length"] = RoundEstimate(Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture)),
                    // What the optimizer estimates for an equality it cannot see the value of, such as one on
                    // a local variable: the density times the rows it was measured over.
                    ["average_rows_per_value"] = rows is null ? null : Math.Round(density * rows.Value, 2)
                });
            }
            return vector;
        }
        catch (SqlException ex) when (conn.State == ConnectionState.Open)
        {
            unavailable.Add(UnavailableSection.From("density_vector", ex));
            return null;
        }
    }

    /// <summary>
    /// A histogram key, which SQL Server returns as sql_variant. A decimal key stays SqlDecimal, which holds
    /// all 38 digits: GetValue would make it a System.Decimal, whose 28 or 29 digits throw OverflowException
    /// for a decimal(38, 0) from 2^96 up, or for one with more than 28 decimal places.
    /// </summary>
    private static object? ReadKey(SqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) return null;
        return reader.GetSqlValue(ordinal) is SqlDecimal number ? number : reader.GetValue(ordinal);
    }

    /// <summary>
    /// A histogram key as text, written the way SQL Server would read it back: ISO 8601 for dates and
    /// times, invariant culture for numbers, hexadecimal for binary.
    /// </summary>
    internal static string? FormatHistogramKey(object? value, string? baseType) => value switch
    {
        null or DBNull => null,
        DateTime d when string.Equals(baseType, "date", StringComparison.OrdinalIgnoreCase)
            => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        DateTime d => d.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture).TrimEnd('.'),
        DateTimeOffset o => o.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz", CultureInfo.InvariantCulture),
        TimeSpan t => t.ToString("c", CultureInfo.InvariantCulture),
        bool b => b ? "1" : "0",
        byte[] bytes => "0x" + Convert.ToHexString(bytes),
        double f => f.ToString("R", CultureInfo.InvariantCulture),
        float f => f.ToString("R", CultureInfo.InvariantCulture),
        // SqlDecimal writes its digits with a dot whatever the culture.
        SqlDecimal number => number.ToString(),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()
    };

    private static string FormatNumber(object value) =>
        RoundEstimate(value) is IFormattable f ? f.ToString(null, CultureInfo.InvariantCulture) : value.ToString() ?? "";
}
