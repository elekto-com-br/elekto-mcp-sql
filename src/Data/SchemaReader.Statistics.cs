// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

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
        "MIN(500 + 20% of rows, SQRT(1000 * rows)), where rows is the table's row count when the statistic "
        + "was last updated: the dynamic threshold of compatibility level 130 and later. 500 for a table of "
        + "500 rows or fewer.";

    private const string TraceFlag2371Rule =
        "MIN(500 + 20% of rows, SQRT(1000 * rows)), where rows is the table's row count when the statistic "
        + "was last updated: the dynamic threshold, which trace flag 2371 turns on below compatibility level "
        + "130. 500 for a table of 500 rows or fewer.";

    private const string FixedThresholdRule =
        "500 + 20% of rows, where rows is the table's row count when the statistic was last updated: the "
        + "threshold below compatibility level 130 (trace flag 2371 would make it dynamic). 500 for a table "
        + "of 500 rows or fewer.";

    private const string TraceFlagsUnreadableNote =
        "DBCC TRACESTATUS could not be read, so trace flag 2371 is assumed off for the automatic-update "
        + "threshold.";

    private const string AsyncStatisticsNote =
        "AUTO_UPDATE_STATISTICS_ASYNC is ON: a compilation that finds a statistic past its threshold "
        + "compiles with it as it is and queues the update.";

    private const string AutoUpdateOffNote =
        "AUTO_UPDATE_STATISTICS is OFF: statistics change only when a job or a person updates them.";

    /// <summary>Base types whose values the histogram lookup converts and compares.</summary>
    private static readonly HashSet<string> ComparableKeyTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "money", "smallmoney", "float", "real",
        "bit", "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "time",
        "char", "varchar", "nchar", "nvarchar", "binary", "varbinary", "uniqueidentifier"
    };

    private static readonly HashSet<string> CharacterTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        "char", "varchar", "nchar", "nvarchar"
    };

    /// <summary>A collation name as sys.columns reports it, checked before it is written into a statement.</summary>
    private static readonly Regex CollationPattern = new(@"^[A-Za-z0-9_]+$", RegexOptions.Compiled);

    private sealed record TableRef(int ObjectId, string Schema, string Name);

    private sealed record StatisticsSettings(int CompatibilityLevel, bool AutoCreate, bool AutoUpdate, bool AutoUpdateAsync);

    private sealed record HistogramStep(
        int Step, object? Key, string? KeyType, object RangeRows, object EqualRows, long DistinctRangeRows,
        object AverageRangeRows, int? ComparedToValue);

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
        var unavailable = new List<object>();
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

        var hidden = statistics.Count(s => s["contents_visible"] is false);
        if (hidden > 0)
            missing.Add($"{hidden} of the {statistics.Count} statistics have their contents hidden: SQL Server "
                        + "shows them only to a login that can SELECT every column they cover. SELECT on the "
                        + "table, or db_datareader, gives access.");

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
            var chosen = FindStatistic(statistics, statistic, target);
            Dictionary<string, object?>? histogram = null;
            Dictionary<string, object?>? lookup = null;

            // Hidden contents are already announced above; an empty histogram would only repeat it wrongly.
            if (chosen["contents_visible"] is true)
                (histogram, lookup) = ReadHistogram(conn, target, chosen, value, tableRows, unavailable);

            result["histogram"] = histogram;
            if (value is not null) result["value_lookup"] = lookup;
        }

        var notes = new List<string>();
        if (settings.AutoUpdateAsync) notes.Add(AsyncStatisticsNote);
        if (!settings.AutoUpdate) notes.Add(AutoUpdateOffNote);
        if (notes.Count > 0) result["notes"] = notes;

        var visibility = Visibility(missing);
        if (unavailable.Count > 0) visibility["unavailable"] = unavailable;
        result["visibility"] = visibility;

        return JsonSerializer.Serialize(result);
    }

    /// <summary>
    /// The one table or view a caller named. Several matches across schemas fail rather than merge, and
    /// none fails saying whether the object is missing or hidden, as far as the permissions tell.
    /// </summary>
    private TableRef ResolveTableOrView(SqlConnection conn, string table, string? schema)
    {
        var matches = new List<TableRef>();
        using (var cmd = CreateCommand(conn, """
            SELECT o.object_id, s.name, o.name
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE o.name = @table
              AND (@schema IS NULL OR s.name = @schema)
              AND o.type IN ('U', 'V')
            ORDER BY s.name;
            """))
        {
            cmd.Parameters.AddWithValue("@table", table);
            cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
                matches.Add(new TableRef(reader.GetInt32(0), reader.GetString(1), reader.GetString(2)));
        }

        if (matches.Count == 1) return matches[0];

        if (matches.Count > 1)
            throw new ToolInputException(
                $"'{table}' exists in more than one schema: {string.Join(", ", matches.Select(m => m.Schema))}.",
                "Pass 'schema' to say which one.",
                new { schema = matches[0].Schema, table });

        var where = schema is null ? "" : $" in schema '{schema}'";
        var probe = ProbeAccess(conn);
        throw new ToolInputException(
            $"No table or view named '{table}'{where} is visible to this login.",
            probe.TablesComplete
                ? "The login can see every table and view, so this one does not exist. list_tables lists the ones that do."
                : "Either it does not exist, or the login holds no permission on it and SQL Server hides it "
                  + "without an error. list_tables lists what the login can see; " + CheckPermissionsHint,
            null);
    }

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

        using var cmd = CreateCommand(conn, $"""
            SELECT s.stats_id,
                   s.name,
                   CASE WHEN s.auto_created = 1 THEN 'auto_created'
                        WHEN s.user_created = 1 THEN 'user_created'
                        WHEN i.index_id IS NOT NULL THEN 'index'
                        ELSE 'other' END AS origin,
                   (SELECT STRING_AGG(c.name, ', ') WITHIN GROUP (ORDER BY sc.stats_column_id)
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

            // Incremental statistics are updated partition by partition, against thresholds this
            // table-level figure does not describe, so none is claimed for them. Nor for a statistic that
            // was never built (an index created on an empty table): it reports no rows to measure from.
            long? threshold = visible && !incremental && lastUpdated is not null
                ? AutoUpdateThreshold(unfilteredRows ?? rows ?? 0, dynamicThreshold)
                : null;

            statistics.Add(new Dictionary<string, object?>
            {
                ["name"] = reader.GetString(reader.GetOrdinal("name")),
                ["stats_id"] = reader.GetInt32(reader.GetOrdinal("stats_id")),
                ["origin"] = reader.GetString(reader.GetOrdinal("origin")),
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
                ["histogram_low"] = FormatHistogramKey(GetNullable(reader, "histogram_low"), keyType),
                ["histogram_high"] = FormatHistogramKey(GetNullable(reader, "histogram_high"), keyType),
                ["auto_update_threshold"] = threshold,
                ["modifications_until_auto_update"] = threshold is null || modifications is null
                    ? null
                    : Math.Max(0, threshold.Value - modifications.Value),
                // Due: the next compilation that loads it updates it, or with asynchronous updates queues
                // the update. Never for NORECOMPUTE, nor with automatic updates off.
                ["auto_update_due"] = threshold is null || modifications is null
                    ? null
                    : settings.AutoUpdate && !noRecompute && modifications.Value >= threshold.Value
            });
        }

        return statistics;
    }

    /// <summary>
    /// The modification count at which a statistic is due for an automatic update, by the documented rule:
    /// 500 when the table had 500 rows or fewer; otherwise 500 + 20% of the rows, or, with the dynamic
    /// threshold (compatibility level 130 and later, or trace flag 2371), the smaller of that and
    /// SQRT(1000 * rows).
    /// </summary>
    internal static long AutoUpdateThreshold(long rows, bool dynamic)
    {
        if (rows <= 500) return 500;

        var proportional = 500 + 0.20 * rows;
        var threshold = dynamic ? Math.Min(proportional, Math.Sqrt(1000.0 * rows)) : proportional;
        return (long)Math.Ceiling(threshold);
    }

    private static Dictionary<string, object?> FindStatistic(
        List<Dictionary<string, object?>> statistics, string statistic, TableRef target)
    {
        var exact = statistics.FirstOrDefault(s => string.Equals((string)s["name"]!, statistic, StringComparison.Ordinal));
        if (exact is not null) return exact;

        var loose = statistics.Where(s => string.Equals((string)s["name"]!, statistic, StringComparison.OrdinalIgnoreCase)).ToList();
        if (loose.Count == 1) return loose[0];

        var names = statistics.Select(s => (string)s["name"]!).ToList();
        throw new ToolInputException(
            $"[{target.Schema}].[{target.Name}] has no statistic named '{statistic}'.",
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
        List<object> unavailable)
    {
        var statsId = (int)chosen["stats_id"]!;
        var statisticName = (string)chosen["name"]!;

        string? leadingColumn = null, baseType = null, collation = null, declaration = null;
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
                collation = reader.IsDBNull(5) ? null : reader.GetString(5);
                if (baseType is not null)
                    declaration = SqlTypeFormatter.Format(baseType, reader.GetInt16(2), reader.GetByte(3), reader.GetByte(4));
            }
        }

        if (value is not null)
            CheckValueConverts(conn, value, leadingColumn, baseType, declaration);

        var steps = ReadHistogramSteps(conn, target.ObjectId, statsId, value, baseType, declaration, collation);
        var lookup = value is null ? null : LocateValue(value, steps, chosen["modification_counter"]);
        var (from, to) = StepWindow(steps, lookup);

        var histogram = new Dictionary<string, object?>
        {
            ["statistic"] = statisticName,
            ["leading_column"] = leadingColumn,
            ["type_declaration"] = declaration,
            ["step_count"] = steps.Count,
            ["steps_shown"] = from == 0 && to == steps.Count - 1
                ? "all"
                : $"steps {steps[from].Step} to {steps[to].Step} of {steps.Count}, around the value; call without "
                  + "'value' for every step",
            // A histogram runs to 200 steps; as rows of values under one header it costs a third of what
            // the same steps cost as objects.
            ["step_columns"] = HistogramStepColumns,
            ["steps"] = steps.Skip(from).Take(to - from + 1).Select(s => new object?[]
            {
                s.Step, FormatHistogramKey(s.Key, s.KeyType), RoundEstimate(s.RangeRows), RoundEstimate(s.EqualRows),
                s.DistinctRangeRows, RoundEstimate(s.AverageRangeRows)
            }).ToList(),
            ["density_vector"] = TryReadDensityVector(conn, target, statisticName, tableRows, unavailable)
        };

        return (histogram, lookup);
    }

    private static readonly string[] HistogramStepColumns =
        ["step", "range_high_key", "range_rows", "equal_rows", "distinct_range_rows", "average_range_rows"];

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

    private void CheckValueConverts(SqlConnection conn, string value, string? column, string? baseType, string? declaration)
    {
        if (baseType is null || declaration is null || !ComparableKeyTypes.Contains(baseType))
            throw new ToolInputException(
                $"A value cannot be looked up in this histogram: its first column{(column is null ? "" : $", {column},")} "
                + $"is of type {baseType ?? "unknown"}, which this tool does not compare.",
                "Call without 'value' to read the histogram steps themselves.",
                null);

        // The declaration is composed from the catalog, never from the caller; the value goes as a parameter.
        // DATEFORMAT ymd keeps an ISO date such as 2026-11-27 from being read as year-day-month under
        // languages that default to dmy, which datetime and smalldatetime would otherwise honour.
        using var cmd = CreateCommand(conn, $"""
            SET DATEFORMAT ymd;
            SELECT CASE WHEN TRY_CONVERT({declaration}, @value) IS NULL THEN 0 ELSE 1 END;
            """);
        cmd.Parameters.Add(new SqlParameter("@value", System.Data.SqlDbType.NVarChar, 4000) { Value = value });
        if (Convert.ToInt32(cmd.ExecuteScalar(), CultureInfo.InvariantCulture) == 1) return;

        throw new ToolInputException(
            $"'{value}' cannot be converted to {declaration}, the type of column {column}.",
            "Write the value as SQL Server reads that type: dates and times in ISO 8601, such as '2026-11-27' "
            + "or '2026-11-27T14:30:00', and numbers with a dot for decimals.",
            null);
    }

    private List<HistogramStep> ReadHistogramSteps(
        SqlConnection conn, int objectId, int statsId, string? value, string? baseType, string? declaration, string? collation)
    {
        var compare = value is not null && declaration is not null;
        var collate = compare && baseType is not null && CharacterTypes.Contains(baseType)
                      && collation is not null && CollationPattern.IsMatch(collation)
            ? $" COLLATE {collation}"
            : "";

        var prelude = compare
            ? $"SET DATEFORMAT ymd; DECLARE @typed {declaration} = TRY_CONVERT({declaration}, @value);"
            : "";
        var comparison = compare
            ? $"""
              CASE WHEN h.range_high_key IS NULL THEN NULL
                   WHEN CAST(h.range_high_key AS {declaration}){collate} = @typed{collate} THEN 0
                   WHEN CAST(h.range_high_key AS {declaration}){collate} > @typed{collate} THEN 1
                   ELSE -1 END
              """
            : "CAST(NULL AS int)";

        using var cmd = CreateCommand(conn, $"""
            {prelude}
            SELECT h.step_number,
                   h.range_high_key,
                   CAST(SQL_VARIANT_PROPERTY(h.range_high_key, 'BaseType') AS nvarchar(128)) AS key_type,
                   h.range_rows,
                   h.equal_rows,
                   h.distinct_range_rows,
                   h.average_range_rows,
                   {comparison} AS compared_to_value
            FROM sys.dm_db_stats_histogram(@objectId, @statsId) h
            ORDER BY h.step_number;
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);
        cmd.Parameters.AddWithValue("@statsId", statsId);
        if (compare)
            cmd.Parameters.Add(new SqlParameter("@value", System.Data.SqlDbType.NVarChar, 4000) { Value = value });

        var steps = new List<HistogramStep>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            steps.Add(new HistogramStep(
                reader.GetInt32(0),
                reader.IsDBNull(1) ? null : reader.GetValue(1),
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
    /// as the statistics functions but is not a SELECT. Null, and listed as unavailable, when it fails.
    /// </summary>
    private List<Dictionary<string, object?>>? TryReadDensityVector(
        SqlConnection conn, TableRef target, string statistic, long? tableRows, List<object> unavailable)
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
                    // a local variable: the density times the table's current row count.
                    ["average_rows_per_value"] = tableRows is null ? null : Math.Round(density * tableRows.Value, 2)
                });
            }
            return vector;
        }
        catch (SqlException ex)
        {
            unavailable.Add(new { section = "density_vector", error_number = ex.Number, error = ex.Message });
            return null;
        }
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
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()
    };

    private static string FormatNumber(object value) =>
        RoundEstimate(value) is IFormattable f ? f.ToString(null, CultureInfo.InvariantCulture) : value.ToString() ?? "";
}
