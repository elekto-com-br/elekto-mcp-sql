// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// Encapsulates all SQL Server 2017+ queries.
/// Uses sys.* views instead of INFORMATION_SCHEMA for richer and more precise metadata.
/// </summary>
public sealed partial class SchemaReader
{
    private readonly Func<SqlConnection> _openConnection;
    private readonly int _defaultTimeoutSeconds;

    private static readonly Regex IdentifierPattern =
        new(@"^[a-zA-Z_][a-zA-Z0-9_$#]*$", RegexOptions.Compiled);

    private static readonly Regex AggregatePattern =
        new(
            @"^(?<func>COUNT|SUM|AVG|MIN|MAX)\s*\(\s*(?<col>\*|[a-zA-Z_][a-zA-Z0-9_$#]*)\s*\)\s*(?:AS\s+(?<alias>[a-zA-Z_][a-zA-Z0-9_$#]*))?$",
            RegexOptions.Compiled | RegexOptions.IgnoreCase);

    public SchemaReader(string connectionString, int defaultTimeoutSeconds = 30)
        : this(() => OpenNew(connectionString), defaultTimeoutSeconds)
    {
    }

    /// <summary>
    /// Reads through connections the caller opens. Lets the tests run every query as a restricted
    /// login (EXECUTE AS on the connection) without the server having to accept that login's password.
    /// </summary>
    internal SchemaReader(Func<SqlConnection> openConnection, int defaultTimeoutSeconds = 30)
    {
        _openConnection = openConnection;
        _defaultTimeoutSeconds = defaultTimeoutSeconds > 0 ? defaultTimeoutSeconds : 30;
    }

    private static SqlConnection OpenNew(string connectionString)
    {
        var conn = new SqlConnection(connectionString);
        conn.Open();
        return conn;
    }

    /// <summary>
    /// Opens a connection. Whatever fails here fails before any query runs, so it is reported as a
    /// <see cref="ConnectionFailedException"/>, never as a query SQL Server rejected.
    /// </summary>
    private SqlConnection OpenConnection()
    {
        try
        {
            return _openConnection();
        }
        catch (SqlException ex)
        {
            throw new ConnectionFailedException(ex);
        }
        catch (InvalidOperationException ex)
        {
            throw new ConnectionFailedException(ex);
        }
    }

    private SqlCommand CreateCommand(SqlConnection conn, string sql)
    {
        var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.CommandTimeout = _defaultTimeoutSeconds;
        return cmd;
    }

    /// <summary>Executes a query and serializes the result as a JSON array of objects.</summary>
    private static string QueryToJson(SqlCommand cmd) =>
        JsonSerializer.Serialize(QueryToRows(cmd), new JsonSerializerOptions { WriteIndented = false });

    /// <summary>Executes a query and materialises the rows.</summary>
    private static List<Dictionary<string, object?>> QueryToRows(SqlCommand cmd)
    {
        using var reader = cmd.ExecuteReader();
        var rows = new List<Dictionary<string, object?>>();
        while (reader.Read())
        {
            var row = new Dictionary<string, object?>();
            for (int i = 0; i < reader.FieldCount; i++)
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            rows.Add(row);
        }
        return rows;
    }

    #region Listings

    /// <summary>Returns a single-object overview of the current database.</summary>
    public string GetDatabaseOverview()
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, """
            SELECT
                DB_NAME()                                                                AS database_name,
                SUSER_SNAME()                                                            AS connected_user,
                CAST(SERVERPROPERTY('MachineName')   AS NVARCHAR(128))                   AS machine_name,
                ISNULL(CAST(SERVERPROPERTY('InstanceName') AS NVARCHAR(128)), 'DEFAULT') AS instance_name,
                @@SERVERNAME                                                             AS server_name,
                (SELECT COUNT(*) FROM sys.tables)                                        AS table_count,
                (SELECT COUNT(*) FROM sys.views)                                         AS view_count,
                (SELECT COUNT(*) FROM sys.procedures)                                    AS procedure_count,
                (SELECT COUNT(*) FROM sys.objects WHERE type IN ('FN','IF','TF'))        AS function_count,
                (SELECT COUNT(*) FROM sys.schemas
                 WHERE name NOT IN ('sys','guest','INFORMATION_SCHEMA',
                                    'db_owner','db_accessadmin','db_securityadmin',
                                    'db_ddladmin','db_backupoperator','db_datareader',
                                    'db_datawriter','db_denydatareader','db_denydatawriter')) AS schema_count,
                (SELECT CAST(SUM(size) * 8.0 / 1024 AS DECIMAL(10,2))
                 FROM sys.database_files)                                                AS size_mb;
            """);

        var row = new Dictionary<string, object?>();
        using (var reader = cmd.ExecuteReader())
        {
            if (!reader.Read()) return "{}";

            for (int i = 0; i < reader.FieldCount; i++)
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : reader.GetValue(i);
        }

        // The counts above are of what the login can see, which is not always what exists. This is
        // the tool callers are told to start with, so it is where a short view is first announced.
        var probe = ProbeAccess(conn);
        row["visibility"] = Visibility([
            probe.TablesComplete ? null : NoTableVisibilityNote,
            probe.ModulesComplete ? null : NoViewDefinitionNote,
            DefinitionsHiddenNote(probe)
        ]);

        return JsonSerializer.Serialize(row);
    }

    /// <summary>
    /// Joined after a <c>sys.tables t</c>: each table's rows (<c>r.row_count</c>) and reserved pages, split
    /// into the heap or clustered index with its LOB and row-overflow pages (<c>pg.data_pages</c>) and its
    /// nonclustered indexes (<c>pg.index_pages</c>).
    /// </summary>
    /// <remarks>
    /// Rows are counted on the heap or clustered index alone, since every nonclustered index holds them
    /// again, and apart from the pages: joined to its allocation units, a partition repeats its row count
    /// once per unit, two for a table with a LOB column. No allocation unit type marks index pages; the
    /// index_id of the partition is what tells an index from the data. Dropped units (type 0), which SQL
    /// Server frees in the background, are left out.
    /// </remarks>
    private const string TableRowsAndPages = """
        OUTER APPLY (SELECT SUM(p.rows) AS row_count
                     FROM sys.partitions p
                     WHERE p.object_id = t.object_id AND p.index_id IN (0, 1)) r
        OUTER APPLY (SELECT SUM(CASE WHEN p.index_id IN (0, 1) THEN au.total_pages ELSE 0 END) AS data_pages,
                            SUM(CASE WHEN p.index_id > 1 THEN au.total_pages ELSE 0 END) AS index_pages
                     FROM sys.partitions p
                     JOIN sys.allocation_units au
                       ON au.container_id = CASE au.type WHEN 2 THEN p.partition_id ELSE p.hobt_id END
                     WHERE p.object_id = t.object_id AND au.type IN (1, 2, 3)) pg
        """;

    public string GetSchemaSummary(string? schema)
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, $"""
            WITH table_stats AS (
                SELECT
                    t.schema_id,
                    SUM(COALESCE(r.row_count, 0)) AS row_count_approx,
                    SUM(COALESCE(pg.data_pages, 0)) AS data_pages,
                    SUM(COALESCE(pg.index_pages, 0)) AS index_pages
                FROM sys.tables t
                {TableRowsAndPages}
                GROUP BY t.schema_id
            )
            SELECT
                s.name AS schema_name,
                (SELECT COUNT(*) FROM sys.tables t WHERE t.schema_id = s.schema_id) AS table_count,
                (SELECT COUNT(*) FROM sys.views v WHERE v.schema_id = s.schema_id) AS view_count,
                (SELECT COUNT(*) FROM sys.procedures p WHERE p.schema_id = s.schema_id) AS procedure_count,
                (SELECT COUNT(*) FROM sys.objects o WHERE o.schema_id = s.schema_id AND o.type IN ('FN','IF','TF')) AS function_count,
                COALESCE(ts.row_count_approx, 0) AS row_count_approx,
                CAST(COALESCE(ts.data_pages, 0) * 8.0 / 1024 AS DECIMAL(18,2)) AS data_mb,
                CAST(COALESCE(ts.index_pages, 0) * 8.0 / 1024 AS DECIMAL(18,2)) AS index_mb,
                CAST((COALESCE(ts.data_pages, 0) + COALESCE(ts.index_pages, 0)) * 8.0 / 1024 AS DECIMAL(18,2)) AS total_mb
            FROM sys.schemas s
            LEFT JOIN table_stats ts ON ts.schema_id = s.schema_id
            WHERE s.name NOT IN ('sys','guest','INFORMATION_SCHEMA',
                                 'db_owner','db_accessadmin','db_securityadmin',
                                 'db_ddladmin','db_backupoperator','db_datareader',
                                 'db_datawriter','db_denydatareader','db_denydatawriter')
              AND (@schema IS NULL OR s.name = @schema)
            ORDER BY table_count DESC, total_mb DESC, s.name;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        return QueryToJson(cmd);
    }

    public string ListSchemas()
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, $"""
            SELECT s.name AS schema_name,
                   p.name AS owner,
                   ep.value AS description
            FROM sys.schemas s
            -- LEFT, because a login without VIEW DEFINITION may not see the owner, and the schema
            -- must not disappear with it.
            LEFT JOIN sys.database_principals p ON s.principal_id = p.principal_id
            {DescriptionJoin(3, "s.schema_id")}
            WHERE s.name NOT IN ('sys','guest','INFORMATION_SCHEMA',
                                 'db_owner','db_accessadmin','db_securityadmin',
                                 'db_ddladmin','db_backupoperator','db_datareader',
                                 'db_datawriter','db_denydatareader','db_denydatawriter')
            ORDER BY s.name;
            """);
        return JsonSerializer.Serialize(DescribedRows(cmd));
    }

    /// <summary>
    /// Turns a caller-supplied name filter into a LIKE pattern. A pattern with no <c>%</c> is taken
    /// as "contains", because that is what someone typing a bare name means; a pattern that already
    /// carries wildcards is passed through as written.
    /// </summary>
    private static object ToLikePattern(string? pattern)
    {
        if (string.IsNullOrWhiteSpace(pattern)) return DBNull.Value;

        var trimmed = pattern.Trim();
        return trimmed.Contains('%') ? trimmed : $"%{trimmed}%";
    }

    /// <summary>
    /// Every column across the database whose name matches a pattern, in tables and — unless asked
    /// otherwise — views. Answers "where does this column live?", which is the first question of any
    /// rename, widening or impact review, and which no other tool here could answer.
    /// </summary>
    public string FindColumns(string columnPattern, string? schema, bool includeViews)
    {
        if (string.IsNullOrWhiteSpace(columnPattern))
            throw new ToolInputException(
                "'column_pattern' is required and cannot be empty.",
                "Give part of a column name. A pattern without % matches anywhere in the name; "
                + "add % yourself for a prefix or suffix match.",
                new { column_pattern = "ReferenceDate" });

        if (!string.IsNullOrWhiteSpace(schema)) ValidateIdentifier(schema, "schema");

        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, """
            SELECT s.name  AS schema_name,
                   o.name  AS object_name,
                   CASE o.type WHEN 'U' THEN 'TABLE' ELSE 'VIEW' END AS object_type,
                   c.name  AS column_name,
                   c.column_id,
                   tp.name AS data_type,
                   c.max_length,
                   c.precision,
                   c.scale,
                   c.is_nullable
            FROM sys.columns c
            JOIN sys.objects o  ON c.object_id = o.object_id
            JOIN sys.schemas s  ON o.schema_id = s.schema_id
            JOIN sys.types   tp ON tp.user_type_id = c.user_type_id
            WHERE c.name LIKE @pattern
              AND (o.type = 'U' OR (@includeViews = 1 AND o.type = 'V'))
              AND (@schema IS NULL OR s.name = @schema)
            ORDER BY s.name, o.name, c.column_id;
            """);
        cmd.Parameters.AddWithValue("@pattern", ToLikePattern(columnPattern));
        cmd.Parameters.AddWithValue("@includeViews", includeViews ? 1 : 0);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);

        var matches = new List<Dictionary<string, object?>>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                var dataType = reader.GetString(5);
                matches.Add(new Dictionary<string, object?>
                {
                    ["schema_name"] = reader.GetString(0),
                    ["object_name"] = reader.GetString(1),
                    ["object_type"] = reader.GetString(2),
                    ["column_name"] = reader.GetString(3),
                    ["column_id"] = reader.GetInt32(4),
                    ["data_type"] = dataType,
                    ["type_declaration"] = SqlTypeFormatter.Format(
                        dataType, reader.GetInt16(6), reader.GetByte(7), reader.GetByte(8)),
                    ["is_nullable"] = reader.GetBoolean(9)
                });
            }
        }

        return JsonSerializer.Serialize(new
        {
            column_pattern = columnPattern,
            include_views = includeViews,
            match_count = matches.Count,
            matches
        });
    }

    public string ListTables(string? schema, string? namePattern = null)
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, $"""
            SELECT
                s.name AS schema_name,
                t.name AS table_name,
                COALESCE(r.row_count, 0) AS row_count_approx,
                t.create_date,
                t.modify_date,
                CAST(COALESCE(pg.data_pages, 0) * 8.0 / 1024 AS DECIMAL(18,2)) AS data_mb,
                CAST(COALESCE(pg.index_pages, 0) * 8.0 / 1024 AS DECIMAL(18,2)) AS index_mb,
                ep.value AS description
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            {TableRowsAndPages}
            {DescriptionJoin(1, "t.object_id")}
            WHERE (@schema IS NULL OR s.name = @schema)
              AND (@namePattern IS NULL OR t.name LIKE @namePattern)
            ORDER BY s.name, t.name;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@namePattern", ToLikePattern(namePattern));
        return JsonSerializer.Serialize(DescribedRows(cmd));
    }

    public string ListViews(string? schema, string? namePattern = null)
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, $"""
            SELECT s.name AS schema_name,
                   v.name AS view_name,
                   v.is_replicated,
                   v.with_check_option,
                   ep.value AS description
            FROM sys.views v
            JOIN sys.schemas s ON v.schema_id = s.schema_id
            {DescriptionJoin(1, "v.object_id")}
            WHERE (@schema IS NULL OR s.name = @schema)
              AND (@namePattern IS NULL OR v.name LIKE @namePattern)
            ORDER BY s.name, v.name;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@namePattern", ToLikePattern(namePattern));
        return JsonSerializer.Serialize(DescribedRows(cmd));
    }

    /// <summary>
    /// The complexity columns shared by the procedure and function listings. A module whose definition
    /// the login cannot see gets NULL metrics and <c>definition_visible = 0</c>, not a line count of
    /// zero that reads as an empty body. Without SELECT on sys.sql_expression_dependencies the
    /// reference count is NULL too, instead of the whole listing failing on permission error 229.
    /// </summary>
    private static string ModuleMetricsSql(string objectAlias, bool readSqlDependencies)
    {
        var referenced = readSqlDependencies
            ? $"""
                (
                    SELECT COUNT(DISTINCT sed.referenced_id)
                    FROM sys.sql_expression_dependencies sed
                    WHERE sed.referencing_id = {objectAlias}.object_id
                      AND sed.referenced_id IS NOT NULL
                )
              """
            : "CAST(NULL AS int)";

        return $"""
                CAST(CASE WHEN m.definition IS NULL THEN 0 ELSE 1 END AS bit) AS definition_visible,
                LEN(m.definition) - LEN(REPLACE(m.definition, CHAR(10), '')) + 1 AS line_count,
                (LEN(LOWER(m.definition)) - LEN(REPLACE(LOWER(m.definition), ' join ', ''))) / 6 AS join_count,
                {referenced} AS referenced_object_count
            """;
    }

    public string ListProcedures(string? schema, string? namePattern = null)
    {
        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);
        using var cmd = CreateCommand(conn, $"""
            SELECT
                s.name AS schema_name,
                p.name AS procedure_name,
                p.create_date,
                p.modify_date,
                {ModuleMetricsSql("p", probe.ReadSqlDependencies)},
                ep.value AS description
            FROM sys.procedures p
            JOIN sys.schemas s ON p.schema_id = s.schema_id
            LEFT JOIN sys.sql_modules m ON m.object_id = p.object_id
            {DescriptionJoin(1, "p.object_id")}
            WHERE (@schema IS NULL OR s.name = @schema)
              AND (@namePattern IS NULL OR p.name LIKE @namePattern)
            ORDER BY s.name, p.name;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@namePattern", ToLikePattern(namePattern));
        return JsonSerializer.Serialize(DescribedRows(cmd));
    }

    public string ListFunctions(string? schema, string? namePattern = null)
    {
        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);
        using var cmd = CreateCommand(conn, $"""
            SELECT
                s.name AS schema_name,
                o.name AS function_name,
                CASE o.type
                    WHEN 'FN' THEN 'scalar'
                    WHEN 'IF' THEN 'inline_table'
                    WHEN 'TF' THEN 'multi_statement_table'
                END AS function_type,
                o.create_date,
                o.modify_date,
                {ModuleMetricsSql("o", probe.ReadSqlDependencies)},
                ep.value AS description
            FROM sys.objects o
            JOIN sys.schemas s ON o.schema_id = s.schema_id
            LEFT JOIN sys.sql_modules m ON m.object_id = o.object_id
            {DescriptionJoin(1, "o.object_id")}
            WHERE o.type IN ('FN','IF','TF')
              AND (@schema IS NULL OR s.name = @schema)
              AND (@namePattern IS NULL OR o.name LIKE @namePattern)
            ORDER BY s.name, o.name;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@namePattern", ToLikePattern(namePattern));
        return JsonSerializer.Serialize(DescribedRows(cmd));
    }

    #endregion

    #region Table Schema

    /// <summary>
    /// The structure of one table or view. The name is resolved to one object first, and everything is read by
    /// its object_id: read by name, with no schema given, the tables of that name in every schema came back
    /// merged into one that does not exist, columns, keys and all.
    /// </summary>
    public string GetTableSchema(string table, string? schema)
    {
        ValidateIdentifier(table, nameof(table));
        if (!string.IsNullOrWhiteSpace(schema)) ValidateIdentifier(schema, nameof(schema));

        using var conn = OpenConnection();

        var target = ResolveTableOrView(conn, table, schema);
        var description = ReadObjectDescription(conn, target.ObjectId);
        var columns = ReadColumns(conn, target.ObjectId);

        using var cmdPk = CreateCommand(conn, """
            SELECT c.name AS column_name,
                   ic.key_ordinal,
                   ic.is_descending_key
            FROM sys.indexes i
            JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c        ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.is_primary_key = 1
              AND i.object_id = @objectId
            ORDER BY ic.key_ordinal;
            """);
        cmdPk.Parameters.AddWithValue("@objectId", target.ObjectId);
        var primaryKeys = QueryToJson(cmdPk);

        using var cmdFk = CreateCommand(conn, """
            SELECT fk.name                              AS fk_name,
                   c_from.name                          AS column_name,
                   s_to.name                            AS referenced_schema,
                   o_to.name                            AS referenced_table,
                   c_to.name                            AS referenced_column,
                   fk.delete_referential_action_desc    AS on_delete,
                   fk.update_referential_action_desc    AS on_update
            FROM sys.foreign_keys fk
            JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
            JOIN sys.columns  c_from ON fkc.parent_object_id     = c_from.object_id
                                    AND fkc.parent_column_id     = c_from.column_id
            JOIN sys.objects  o_to   ON fkc.referenced_object_id = o_to.object_id
            JOIN sys.schemas  s_to   ON o_to.schema_id           = s_to.schema_id
            JOIN sys.columns  c_to   ON fkc.referenced_object_id = c_to.object_id
                                    AND fkc.referenced_column_id = c_to.column_id
            WHERE fk.parent_object_id = @objectId
            ORDER BY fk.name, fkc.constraint_column_id;
            """);
        cmdFk.Parameters.AddWithValue("@objectId", target.ObjectId);
        var foreignKeys = QueryToJson(cmdFk);

        using var cmdIdx = CreateCommand(conn, """
            SELECT i.name                   AS index_name,
                   i.type_desc              AS index_type,
                   i.is_unique,
                   -- One ordering serves both aggregates: SQL Server rejects incompatible orderings
                   -- in the same scope. Key columns carry key_ordinal 1..n, included columns carry 0
                   -- and fall through to index_column_id, so each list comes out in its own order.
                   -- The names go to nvarchar(max) first: as sysname, STRING_AGG stops at 4,000
                   -- characters, which a long list of included columns passes.
                   STRING_AGG(CASE WHEN ic.is_included_column = 0 THEN CAST(c.name AS nvarchar(max)) END, ', ')
                       WITHIN GROUP (ORDER BY ic.key_ordinal, ic.index_column_id) AS key_columns,
                   STRING_AGG(CASE WHEN ic.is_included_column = 1 THEN CAST(c.name AS nvarchar(max)) END, ', ')
                       WITHIN GROUP (ORDER BY ic.key_ordinal, ic.index_column_id) AS included_columns,
                   i.filter_definition,
                   -- Declared width of the key, which is what the 900-byte clustered / 1700-byte
                   -- nonclustered limit is checked against. NULL when a MAX column makes it unbounded.
                   CASE WHEN MAX(CASE WHEN ic.is_included_column = 0 AND c.max_length = -1 THEN 1 ELSE 0 END) = 1
                        THEN NULL
                        ELSE SUM(CASE WHEN ic.is_included_column = 0 THEN c.max_length ELSE 0 END)
                   END AS key_length_bytes
            FROM sys.indexes i
            JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c        ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.type > 0
              -- A hypothetical index holds no data and no query uses it; get_index_health lists them.
              AND i.is_hypothetical = 0
              AND i.object_id = @objectId
            GROUP BY i.name, i.type_desc, i.is_unique, i.filter_definition
            ORDER BY i.name;
            """);
        cmdIdx.Parameters.AddWithValue("@objectId", target.ObjectId);
        var indexes = QueryToJson(cmdIdx);

        using var cmdChecks = CreateCommand(conn, """
            SELECT cc.name AS check_name,
                   cc.definition
            FROM sys.check_constraints cc
            WHERE cc.parent_object_id = @objectId
            ORDER BY cc.name;
            """);
        cmdChecks.Parameters.AddWithValue("@objectId", target.ObjectId);
        var checks = QueryToJson(cmdChecks);

        using var cmdUnique = CreateCommand(conn, """
            SELECT kc.name AS unique_constraint_name,
                   STRING_AGG(c.name, ', ') WITHIN GROUP (ORDER BY ic.key_ordinal) AS columns
            FROM sys.key_constraints kc
            JOIN sys.index_columns ic ON ic.object_id = kc.parent_object_id AND ic.index_id = kc.unique_index_id
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE kc.type = 'UQ'
              AND kc.parent_object_id = @objectId
            GROUP BY kc.name
            ORDER BY kc.name;
            """);
        cmdUnique.Parameters.AddWithValue("@objectId", target.ObjectId);
        var uniques = QueryToJson(cmdUnique);

        return JsonSerializer.Serialize(new
        {
            // First, so that what the object is for is read before its columns.
            table = new
            {
                schema = target.Schema,
                name = target.Name,
                type = target.Kind,
                description = description.Text,
                extended_properties = description.OtherProperties
            },
            columns,
            primary_keys = JsonDocument.Parse(primaryKeys).RootElement,
            foreign_keys = JsonDocument.Parse(foreignKeys).RootElement,
            indexes = JsonDocument.Parse(indexes).RootElement,
            checks = JsonDocument.Parse(checks).RootElement,
            unique_constraints = JsonDocument.Parse(uniques).RootElement
        });
    }

    /// <summary>
    /// Reads the columns of a table or view, enriched past what <c>sys.columns</c> states directly:
    /// an unambiguous <c>type_declaration</c>, the length in its declared unit, whether a computed
    /// column is persisted, and every extended property rather than only <c>MS_Description</c>.
    /// </summary>
    private static List<Dictionary<string, object?>> ReadColumns(SqlConnection conn, int objectId)
    {
        var extendedProperties = ReadColumnExtendedProperties(conn, objectId);

        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT c.column_id,
                   c.name                 AS column_name,
                   tp.name                AS data_type,
                   c.max_length,
                   c.precision,
                   c.scale,
                   c.collation_name,
                   c.is_nullable,
                   c.is_identity,
                   c.is_computed,
                   cc.definition          AS computed_definition,
                   cc.is_persisted        AS is_persisted,
                   dc.definition          AS default_value
            FROM sys.columns c
            JOIN sys.types    tp ON c.user_type_id = tp.user_type_id
            LEFT JOIN sys.default_constraints dc
                   ON c.default_object_id = dc.object_id
            LEFT JOIN sys.computed_columns cc
                   ON c.object_id = cc.object_id AND c.column_id = cc.column_id
            WHERE c.object_id = @objectId
            ORDER BY c.column_id;
            """;
        cmd.Parameters.AddWithValue("@objectId", objectId);

        var result = new List<Dictionary<string, object?>>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var columnId = reader.GetInt32(reader.GetOrdinal("column_id"));
            var dataType = reader.GetString(reader.GetOrdinal("data_type"));
            var maxLength = reader.GetInt16(reader.GetOrdinal("max_length"));
            var precision = reader.GetByte(reader.GetOrdinal("precision"));
            var scale = reader.GetByte(reader.GetOrdinal("scale"));

            var properties = extendedProperties.TryGetValue(columnId, out var found)
                ? found
                : new Dictionary<string, object?>();

            result.Add(new Dictionary<string, object?>
            {
                ["column_id"] = columnId,
                ["column_name"] = reader.GetString(reader.GetOrdinal("column_name")),
                ["data_type"] = dataType,
                // The declaration, unambiguous: 'nvarchar(250)', 'decimal(18,6)', 'char(3)'.
                ["type_declaration"] = SqlTypeFormatter.Format(dataType, maxLength, precision, scale),
                // sys.columns.max_length, in BYTES, as the catalog reports it.
                ["max_length"] = maxLength,
                // The same length in the unit the declaration uses; null when the type has no length.
                ["max_length_chars"] = SqlTypeFormatter.GetMaxLengthChars(dataType, maxLength),
                ["precision"] = precision,
                ["scale"] = scale,
                ["collation_name"] = GetNullable(reader, "collation_name"),
                ["is_nullable"] = reader.GetBoolean(reader.GetOrdinal("is_nullable")),
                ["is_identity"] = reader.GetBoolean(reader.GetOrdinal("is_identity")),
                ["is_computed"] = reader.GetBoolean(reader.GetOrdinal("is_computed")),
                ["computed_definition"] = GetNullable(reader, "computed_definition"),
                ["is_persisted"] = GetNullable(reader, "is_persisted"),
                ["default_value"] = GetNullable(reader, "default_value"),
                // Kept as a convenience alias for extended_properties.MS_Description.
                ["description"] = properties.GetValueOrDefault("MS_Description"),
                ["extended_properties"] = properties
            });
        }

        return result;
    }

    /// <summary>
    /// Every extended property of every column of the object, by column_id, not just
    /// <c>MS_Description</c>. Applications routinely keep their own conventions here (display
    /// formats, units, masks), and they are invisible to a reader that only asks for the description.
    /// </summary>
    private static Dictionary<int, Dictionary<string, object?>> ReadColumnExtendedProperties(SqlConnection conn, int objectId)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT ep.minor_id AS column_id,
                   ep.name AS property_name,
                   ep.value AS property_value
            FROM sys.extended_properties ep
            WHERE ep.class = 1
              AND ep.major_id = @objectId
              AND ep.minor_id > 0
            ORDER BY ep.minor_id, ep.name;
            """;
        cmd.Parameters.AddWithValue("@objectId", objectId);

        var result = new Dictionary<int, Dictionary<string, object?>>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var column = reader.GetInt32(0);
            if (!result.TryGetValue(column, out var properties))
            {
                properties = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
                result[column] = properties;
            }

            // sql_variant, so read it as an object and let the serializer render it.
            properties[reader.GetString(1)] = reader.IsDBNull(2) ? null : reader.GetValue(2);
        }

        return result;
    }

    private static object? GetNullable(SqlDataReader reader, string columnName)
    {
        var ordinal = reader.GetOrdinal(columnName);
        return reader.IsDBNull(ordinal) ? null : reader.GetValue(ordinal);
    }

    #endregion

    #region Object Definitions

    /// <summary>
    /// The definition rows of the modules called <paramref name="objectName"/> of the given types.
    /// </summary>
    /// <remarks>
    /// No row used to come back as <c>[]</c>, which reads the same whether the object does not exist
    /// or the login simply cannot see it — SQL Server hides objects without VIEW DEFINITION and says
    /// nothing. It is now a failure that tells the two apart as far as the permissions allow. A row
    /// whose definition is hidden is still returned, with <c>definition_visible = false</c>.
    /// </remarks>
    private string GetObjectDefinition(string objectName, string? schema, string[] types, string kind, string listingTool)
    {
        using var conn = OpenConnection();
        return JsonSerializer.Serialize(
            ReadDefinitions(conn, objectName, schema, types, kind, listingTool).Select(d => d.Row));
    }

    private List<(int ObjectId, Dictionary<string, object?> Row)> ReadDefinitions(
        SqlConnection conn, string objectName, string? schema, string[] types, string kind, string listingTool)
    {
        // The type codes are this class's own constants, never caller input, so they are written into
        // the statement. Splitting a parameter instead (STRING_SPLIT) yields the database collation,
        // which conflicts with sys.objects.type wherever the two differ.
        var typeList = string.Join(", ", types.Select(t => $"'{t}'"));

        using var cmd = CreateCommand(conn, $"""
            SELECT o.object_id,
                   s.name        AS schema_name,
                   o.name        AS object_name,
                   o.type_desc   AS object_type,
                   m.definition  AS definition,
                   CAST(CASE WHEN m.definition IS NULL THEN 0 ELSE 1 END AS bit) AS definition_visible,
                   o.create_date,
                   o.modify_date
            FROM sys.sql_modules m
            JOIN sys.objects o ON m.object_id = o.object_id
            JOIN sys.schemas s ON o.schema_id = s.schema_id
            WHERE o.name = @name
              AND (@schema IS NULL OR s.name = @schema)
              AND o.type IN ({typeList})
            ORDER BY s.name;
            """);
        cmd.Parameters.AddWithValue("@name", objectName);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        var rows = QueryToRows(cmd);

        if (rows.Count == 0)
        {
            var where = schema is null ? "" : $" in schema '{schema}'";
            var probe = ProbeAccess(conn);
            throw new ToolInputException(
                $"No {kind} named '{objectName}'{where} is visible to this login.",
                probe.ViewDefinition
                    ? $"The login can see every {kind}, so this one does not exist. {listingTool} lists the ones that do."
                    : $"Either it does not exist, or the login lacks VIEW DEFINITION and SQL Server hides it "
                      + $"without an error. {listingTool} lists what the login can see; {CheckPermissionsHint}",
                schema is null ? new { schema = "dbo" } : null);
        }

        foreach (var row in rows.Where(r => r["definition"] is null))
            row["definition_hint"] = "The login can see this object but not its text, which needs VIEW DEFINITION. "
                                     + CheckPermissionsHint;

        return rows.ConvertAll(row =>
        {
            var objectId = (int)row["object_id"]!;
            var description = ReadObjectDescription(conn, objectId);

            // Before the definition, which can run to thousands of lines.
            var described = new Dictionary<string, object?>();
            foreach (var (name, value) in row)
            {
                if (name == "object_id") continue;
                if (name == "definition")
                {
                    described["description"] = description.Text;
                    described["extended_properties"] = description.OtherProperties;
                }

                described[name] = value;
            }

            return (objectId, described);
        });
    }

    public string GetViewDefinition(string view, string? schema)
    {
        using var conn = OpenConnection();
        var definitions = ReadDefinitions(conn, view, schema, ["V"], "view", "list_views");

        // The columns are one view's. Those of every view of the name used to come back in one list.
        if (definitions.Count > 1)
            throw InSeveralSchemas(view, "view", definitions.ConvertAll(d => ((string)d.Row["schema_name"]!, "view")));

        // A view's columns live in sys.columns exactly as a table's do, so the same reader applies
        // and the view gets the unambiguous type declaration for free.
        return JsonSerializer.Serialize(new
        {
            definition = definitions.Select(d => d.Row),
            columns = ReadColumns(conn, definitions[0].ObjectId)
        });
    }

    public string GetProcedureDefinition(string procedure, string? schema)
        => GetObjectDefinition(procedure, schema, ["P"], "procedure", "list_procedures");

    public string GetFunctionDefinition(string function, string? schema)
        => GetObjectDefinition(function, schema, ["FN", "IF", "TF"], "function", "list_functions");

    #endregion

    #region Advanced exploration

    /// <summary>
    /// Dependency edges: foreign keys between tables and, when the login may read
    /// sys.sql_expression_dependencies, references among views, procedures and functions.
    /// </summary>
    private static string DependencyEdgesSql(bool includeSqlExpressions)
    {
        var sqlExpressions = includeSqlExpressions
            ? """

                UNION ALL

                SELECT
                    'SQL_EXPRESSION' AS dependency_kind,
                    s1.name AS from_schema,
                    o1.name AS from_object,
                    o1.type_desc AS from_type,
                    s2.name AS to_schema,
                    o2.name AS to_object,
                    o2.type_desc AS to_type
                FROM sys.sql_expression_dependencies d
                JOIN sys.objects o1 ON o1.object_id = d.referencing_id
                JOIN sys.schemas s1 ON s1.schema_id = o1.schema_id
                LEFT JOIN sys.objects o2 ON o2.object_id = d.referenced_id
                LEFT JOIN sys.schemas s2 ON s2.schema_id = o2.schema_id
                WHERE d.referenced_id IS NOT NULL
                  AND (@schema IS NULL OR s1.name = @schema OR s2.name = @schema)
              """
            : "";

        return $"""
            SELECT
                dep.dependency_kind,
                dep.from_schema,
                dep.from_object,
                dep.from_type,
                dep.to_schema,
                dep.to_object,
                dep.to_type
            FROM (
                SELECT
                    'FOREIGN_KEY' AS dependency_kind,
                    sf.name AS from_schema,
                    tf.name AS from_object,
                    'TABLE' AS from_type,
                    st.name AS to_schema,
                    tt.name AS to_object,
                    'TABLE' AS to_type
                FROM sys.foreign_keys fk
                JOIN sys.tables tf ON fk.parent_object_id = tf.object_id
                JOIN sys.schemas sf ON tf.schema_id = sf.schema_id
                JOIN sys.tables tt ON fk.referenced_object_id = tt.object_id
                JOIN sys.schemas st ON tt.schema_id = st.schema_id
                WHERE (@schema IS NULL OR sf.name = @schema OR st.name = @schema){sqlExpressions}
            ) dep
            ORDER BY dep.from_schema, dep.from_object, dep.to_schema, dep.to_object;
            """;
    }

    public string GetDependencyGraph(string? schema)
    {
        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);

        // The result is a bare array, which has nowhere to say that half of it is missing, so a
        // login that cannot read the module references gets a failure that says so rather than
        // the foreign keys alone passed off as the whole graph.
        if (!probe.ReadSqlDependencies)
            throw new ToolInputException(
                "get_dependency_graph needs SELECT on sys.sql_expression_dependencies, which this login lacks.",
                "generate_dependency_dot returns the foreign-key edges it can read and says what is missing. "
                + CheckPermissionsHint,
                null);

        using var cmd = CreateCommand(conn, DependencyEdgesSql(includeSqlExpressions: true));
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        return QueryToJson(cmd);
    }

    public string GetTableUsage(string table, string? schema)
    {
        ValidateIdentifier(table, nameof(table));
        var effectiveSchema = string.IsNullOrWhiteSpace(schema) ? "dbo" : schema;
        ValidateIdentifier(effectiveSchema, nameof(schema));

        using var conn = OpenConnection();

        using var cmdFk = CreateCommand(conn, """
            SELECT
                'FOREIGN_KEY' AS usage_type,
                ss.name AS referencing_schema,
                st.name AS referencing_object,
                'TABLE' AS referencing_type,
                fk.name AS details
            FROM sys.foreign_keys fk
            JOIN sys.tables st ON st.object_id = fk.parent_object_id
            JOIN sys.schemas ss ON ss.schema_id = st.schema_id
            WHERE fk.referenced_object_id = OBJECT_ID(QUOTENAME(@schema) + '.' + QUOTENAME(@table));
            """);
        cmdFk.Parameters.AddWithValue("@schema", effectiveSchema);
        cmdFk.Parameters.AddWithValue("@table", table);
        var fkUsage = QueryToJson(cmdFk);

        // Null rather than an empty list when the login cannot read the references at all: "no
        // module uses this table" and "could not look" must not read the same.
        var probe = ProbeAccess(conn);
        if (!probe.ReadSqlDependencies)
        {
            return JsonSerializer.Serialize(new
            {
                table = new { schema = effectiveSchema, name = table },
                foreign_key_usage = JsonDocument.Parse(fkUsage).RootElement,
                sql_module_usage = (object?)null,
                visibility = Visibility([SqlDependenciesNote(probe)])
            });
        }

        using var cmdSql = CreateCommand(conn, """
            SELECT
                'SQL_REFERENCE' AS usage_type,
                s.name AS referencing_schema,
                o.name AS referencing_object,
                o.type_desc AS referencing_type,
                NULL AS details
            FROM sys.sql_expression_dependencies d
            JOIN sys.objects o ON o.object_id = d.referencing_id
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE d.referenced_id = OBJECT_ID(QUOTENAME(@schema) + '.' + QUOTENAME(@table))
            ORDER BY s.name, o.name;
            """);
        cmdSql.Parameters.AddWithValue("@schema", effectiveSchema);
        cmdSql.Parameters.AddWithValue("@table", table);
        var sqlUsage = QueryToJson(cmdSql);

        return JsonSerializer.Serialize(new
        {
            table = new { schema = effectiveSchema, name = table },
            foreign_key_usage = JsonDocument.Parse(fkUsage).RootElement,
            sql_module_usage = JsonDocument.Parse(sqlUsage).RootElement,
            visibility = Visibility([SqlDependenciesNote(probe)])
        });
    }

    public string GetDataProfile(string table, string? schema, string? columns, int topValues)
    {
        ValidateIdentifier(table, nameof(table));
        var effectiveSchema = string.IsNullOrWhiteSpace(schema) ? "dbo" : schema;
        ValidateIdentifier(effectiveSchema, nameof(schema));

        if (topValues <= 0)
            throw new ArgumentException("'top_values' must be greater than zero.", nameof(topValues));

        var selectedColumns = ParseIdentifierList(columns, "columns");

        using var conn = OpenConnection();

        // The type an alias type stands for decides how its values are ordered and shown.
        var metadata = new List<(string Name, string Type, string BaseType, string Declaration)>();
        using (var cmdColumns = CreateCommand(conn, """
            SELECT c.name AS column_name, tp.name AS data_type, c.max_length, c.precision, c.scale,
                   CASE WHEN tp.is_user_defined = 1 AND tp.is_assembly_type = 0
                        THEN TYPE_NAME(tp.system_type_id) ELSE tp.name END AS base_type
            FROM sys.columns c
            JOIN sys.types tp ON tp.user_type_id = c.user_type_id
            WHERE c.object_id = OBJECT_ID(QUOTENAME(@schema) + '.' + QUOTENAME(@table))
            ORDER BY c.column_id;
            """))
        {
            cmdColumns.Parameters.AddWithValue("@schema", effectiveSchema);
            cmdColumns.Parameters.AddWithValue("@table", table);

            using var reader = cmdColumns.ExecuteReader();
            while (reader.Read())
            {
                var name = reader.GetString(0);
                if (selectedColumns.Count == 0 || selectedColumns.Contains(name, StringComparer.OrdinalIgnoreCase))
                {
                    var dataType = reader.GetString(1);
                    metadata.Add((
                        name,
                        dataType,
                        reader.GetString(5),
                        SqlTypeFormatter.Format(dataType, reader.GetInt16(2), reader.GetByte(3), reader.GetByte(4))));
                }
            }
        }

        var profile = new List<Dictionary<string, object?>>();

        foreach (var (columnName, dataType, baseType, typeDeclaration) in metadata)
        {
            var quotedTable = $"{QuoteName(effectiveSchema)}.{QuoteName(table)}";
            var quotedColumn = QuoteName(columnName);
            var textValue = ProfileText(quotedColumn, baseType);

            var limits = ReadProfileLimits(conn, quotedTable, quotedColumn, textValue);

            var distinctExpression = limits.Comparable
                ? $"COUNT_BIG(DISTINCT {quotedColumn})"
                : "CAST(NULL AS BIGINT)";

            // The values are ordered as the column's type orders them, and only the result becomes text:
            // as text, 10 comes before 9, and a datetime sorts by the name of its month. MIN and MAX
            // refuse bit, the one type that can be compared and not ordered by them.
            var orderedColumn = baseType == "bit" ? $"CAST({quotedColumn} AS TINYINT)" : quotedColumn;
            var minExpression = limits.HasTextValues
                ? ProfileText($"MIN({orderedColumn})", baseType)
                : "CAST(NULL AS NVARCHAR(4000))";
            var maxExpression = limits.HasTextValues
                ? ProfileText($"MAX({orderedColumn})", baseType)
                : "CAST(NULL AS NVARCHAR(4000))";

            long totalRows;
            long nullCount;
            long? distinctCount;
            string? minValue;
            string? maxValue;

            using (var statsCmd = CreateCommand(conn, $"""
                SELECT
                    COUNT_BIG(1) AS total_rows,
                    SUM(CASE WHEN {quotedColumn} IS NULL THEN 1 ELSE 0 END) AS null_count,
                    {distinctExpression} AS distinct_count,
                    {minExpression} AS min_value,
                    {maxExpression} AS max_value
                FROM {quotedTable};
                """))
            using (var statsReader = statsCmd.ExecuteReader())
            {
                if (!statsReader.Read())
                    continue;

                totalRows = statsReader.IsDBNull(0) ? 0L : Convert.ToInt64(statsReader.GetValue(0), CultureInfo.InvariantCulture);
                nullCount = statsReader.IsDBNull(1) ? 0L : Convert.ToInt64(statsReader.GetValue(1), CultureInfo.InvariantCulture);
                distinctCount = statsReader.IsDBNull(2) ? null : Convert.ToInt64(statsReader.GetValue(2), CultureInfo.InvariantCulture);
                minValue = statsReader.IsDBNull(3) ? null : statsReader.GetString(3);
                maxValue = statsReader.IsDBNull(4) ? null : statsReader.GetString(4);
            }

            // Null, not an empty list, where the values cannot be grouped or shown: an empty list says
            // that the column holds no value.
            List<Dictionary<string, object?>>? topValuesRows = null;
            if (limits.HasTextValues)
            {
                topValuesRows = [];
                using var topCmd = CreateCommand(conn, $"""
                    SELECT TOP ({topValues})
                        {textValue} AS value,
                        COUNT_BIG(1) AS frequency
                    FROM {quotedTable}
                    WHERE {quotedColumn} IS NOT NULL
                    GROUP BY {quotedColumn}
                    ORDER BY COUNT_BIG(1) DESC;
                    """);
                using var topReader = topCmd.ExecuteReader();
                while (topReader.Read())
                {
                    topValuesRows.Add(new Dictionary<string, object?>
                    {
                        ["value"] = topReader.IsDBNull(0) ? null : topReader.GetString(0),
                        ["frequency"] = topReader.IsDBNull(1) ? 0L : Convert.ToInt64(topReader.GetValue(1), CultureInfo.InvariantCulture)
                    });
                }
            }

            var columnProfile = new Dictionary<string, object?>
            {
                ["column_name"] = columnName,
                ["data_type"] = dataType,
                ["type_declaration"] = typeDeclaration,
                ["total_rows"] = totalRows,
                ["null_count"] = nullCount,
                ["null_ratio"] = totalRows == 0 ? 0m : Math.Round((decimal)nullCount / totalRows, 6),
                ["distinct_count"] = distinctCount,
                ["min_value"] = minValue,
                ["max_value"] = maxValue,
                ["top_values"] = topValuesRows
            };
            if (limits.Unavailable() is { } unavailable) columnProfile["unavailable"] = unavailable;
            profile.Add(columnProfile);
        }

        return JsonSerializer.Serialize(new
        {
            table = new { schema = effectiveSchema, name = table },
            columns = profile
        });
    }

    /// <summary>
    /// The SQL that turns a value into the text the profile shows. The default style of CONVERT drops the
    /// seconds of a datetime, and reads the bytes of a binary value as UTF-16 text; these come in ISO form,
    /// as the other date types already do, and in hexadecimal.
    /// </summary>
    private static string ProfileText(string expression, string baseType) => baseType switch
    {
        "datetime" or "smalldatetime" => $"TRY_CONVERT(NVARCHAR(4000), {expression}, 121)",
        "binary" or "varbinary" => $"TRY_CONVERT(NVARCHAR(4000), {expression}, 1)",
        _ => $"TRY_CONVERT(NVARCHAR(4000), {expression})"
    };

    /// <summary>
    /// What SQL Server refuses to compute for a column, in its own words; null where it refuses nothing.
    /// </summary>
    /// <param name="CompareError">Why its values cannot be compared, so neither counted distinct nor grouped.</param>
    /// <param name="ConvertError">Why its values cannot be converted to text, the form the profile shows them in.</param>
    private sealed record ProfileLimits(string? CompareError, string? ConvertError)
    {
        public bool Comparable => CompareError is null;

        /// <summary>
        /// Whether the profile can show a minimum, a maximum and the most frequent values. A type that
        /// cannot be compared has none of them, even where its text could be sorted: that order is not the
        /// type's, and TRY_CONVERT gives NULL, without an error, for an xml, json or spatial value longer
        /// than 4,000 characters, so the longest values would be left out in silence.
        /// </summary>
        public bool HasTextValues => CompareError is null && ConvertError is null;

        /// <summary>The fields left null for this reason and not for lack of values, or null when none is.</summary>
        public object? Unavailable()
        {
            if (CompareError is not null)
                return new
                {
                    fields = new[] { "distinct_count", "min_value", "max_value", "top_values" },
                    reason = "SQL Server cannot compare the values of this column, so it cannot count them distinct, "
                             + $"order them or group them. SQL Server's error: {CompareError}"
                };

            if (ConvertError is not null)
                return new
                {
                    fields = new[] { "min_value", "max_value", "top_values" },
                    reason = "SQL Server cannot convert the values of this column to text, the form this profile "
                             + $"shows them in. SQL Server's error: {ConvertError}"
                };

            return null;
        }
    }

    /// <summary>
    /// Asks SQL Server, which compiles the two expressions without running them, whether the column can be
    /// counted distinct (error 8117 when not) and converted to text (error 529). The answer covers what a
    /// list of types would miss: an alias type over text, a column under Always Encrypted, a type that a
    /// later version adds. Any other error, such as a refused permission, is left for the profile's own
    /// queries to raise.
    /// </summary>
    private ProfileLimits ReadProfileLimits(
        SqlConnection conn, string quotedTable, string quotedColumn, string textValue)
    {
        using var cmd = CreateCommand(conn, """
            SELECT
                (SELECT MAX(error_message) FROM sys.dm_exec_describe_first_result_set(@compare, NULL, 0)
                 WHERE error_number = 8117),
                (SELECT MAX(error_message) FROM sys.dm_exec_describe_first_result_set(@convert, NULL, 0)
                 WHERE error_number = 529);
            """);
        cmd.Parameters.AddWithValue("@compare", $"SELECT COUNT_BIG(DISTINCT {quotedColumn}) FROM {quotedTable};");
        cmd.Parameters.AddWithValue("@convert", $"SELECT {textValue} FROM {quotedTable};");

        using var reader = cmd.ExecuteReader();
        reader.Read();
        return new ProfileLimits(
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    private const string HypotheticalIndexesNote =
        "hypothetical_indexes lists indexes the Database Engine Tuning Advisor creates to weigh an index "
        + "without building it: they hold statistics but no data, no query uses them, and one still here is "
        + "usually left over from a tuning session. They are left out of duplicate_indexes and "
        + "unused_indexes; DROP INDEX removes one.";

    public string GetIndexHealth(string? schema)
    {
        using var conn = OpenConnection();
        var unavailable = new List<UnavailableSection>();

        // Two indexes are duplicates when each serves the queries the other does: B-trees on one table
        // with the same keys in the same order, in the same directions or all reversed (a backward scan
        // reads one in the other's order), the same included columns in any order, and the same filter.
        // XML, spatial and columnstore indexes are not compared: a secondary XML index has the column of
        // its primary, which cannot be dropped without it. Each pair says which index is unique, since
        // that one enforces a rule, and which is clustered. The names go to nvarchar(max) before they
        // are joined: as sysname, STRING_AGG stops at 4,000 characters, which a long list of included
        // columns passes, and the whole call would fail.
        using var duplicateCmd = CreateCommand(conn, """
            WITH idx AS (
                SELECT
                    s.name AS schema_name,
                    t.name AS table_name,
                    i.name AS index_name,
                    i.index_id,
                    i.type_desc,
                    i.is_unique,
                    i.filter_definition,
                    -- One ordering serves every aggregate, as SQL Server requires: the keys by position,
                    -- then the included columns, whose key_ordinal is 0, by name.
                    STRING_AGG(CASE WHEN ic.is_included_column = 0 THEN CAST(c.name AS nvarchar(max)) END, ',')
                        WITHIN GROUP (ORDER BY ic.key_ordinal, c.name) AS key_cols,
                    STRING_AGG(CASE WHEN ic.is_included_column = 1 THEN CAST(c.name AS nvarchar(max)) END, ',')
                        WITHIN GROUP (ORDER BY ic.key_ordinal, c.name) AS include_cols,
                    STRING_AGG(CASE WHEN ic.is_included_column = 0
                                    THEN CAST(QUOTENAME(c.name) AS nvarchar(max))
                                         + CASE WHEN ic.is_descending_key = 1 THEN N' DESC' ELSE N' ASC' END END, ',')
                        WITHIN GROUP (ORDER BY ic.key_ordinal, c.name) AS key_order,
                    STRING_AGG(CASE WHEN ic.is_included_column = 0
                                    THEN CAST(QUOTENAME(c.name) AS nvarchar(max))
                                         + CASE WHEN ic.is_descending_key = 1 THEN N' ASC' ELSE N' DESC' END END, ',')
                        WITHIN GROUP (ORDER BY ic.key_ordinal, c.name) AS key_order_reversed,
                    STRING_AGG(CASE WHEN ic.is_included_column = 1 THEN CAST(QUOTENAME(c.name) AS nvarchar(max)) END, ',')
                        WITHIN GROUP (ORDER BY ic.key_ordinal, c.name) AS include_set
                FROM sys.tables t
                JOIN sys.schemas s ON s.schema_id = t.schema_id
                JOIN sys.indexes i ON i.object_id = t.object_id
                JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.type IN (1, 2)
                  AND i.is_hypothetical = 0
                  AND i.is_primary_key = 0
                  AND i.is_unique_constraint = 0
                  AND (@schema IS NULL OR s.name = @schema)
                GROUP BY s.name, t.name, i.name, i.index_id, i.type_desc, i.is_unique, i.filter_definition
            )
            SELECT
                a.schema_name,
                a.table_name,
                a.index_name AS index_a,
                b.index_name AS index_b,
                a.key_cols,
                a.include_cols,
                a.filter_definition,
                a.type_desc AS index_a_type,
                b.type_desc AS index_b_type,
                a.is_unique AS index_a_is_unique,
                b.is_unique AS index_b_is_unique
            FROM idx a
            JOIN idx b
              ON a.schema_name = b.schema_name
             AND a.table_name = b.table_name
             AND a.index_id < b.index_id
             AND (a.key_order = b.key_order OR a.key_order = b.key_order_reversed)
             AND ISNULL(a.include_set, N'') = ISNULL(b.include_set, N'')
             AND ISNULL(a.filter_definition, N'') COLLATE Latin1_General_BIN2
                 = ISNULL(b.filter_definition, N'') COLLATE Latin1_General_BIN2
            ORDER BY a.schema_name, a.table_name, a.index_name;
            """);
        duplicateCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        var duplicateIndexes = QueryToJson(duplicateCmd);

        // Read from the catalog, like the duplicates, so no server permission is needed.
        using var hypotheticalCmd = CreateCommand(conn, """
            SELECT
                s.name AS schema_name,
                t.name AS table_name,
                i.name AS index_name,
                STRING_AGG(CASE WHEN ic.is_included_column = 0 THEN CAST(c.name AS nvarchar(max)) END, ',')
                    WITHIN GROUP (ORDER BY ic.key_ordinal, ic.index_column_id) AS key_cols,
                STRING_AGG(CASE WHEN ic.is_included_column = 1 THEN CAST(c.name AS nvarchar(max)) END, ',')
                    WITHIN GROUP (ORDER BY ic.key_ordinal, ic.index_column_id) AS include_cols
            FROM sys.tables t
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            JOIN sys.indexes i ON i.object_id = t.object_id
            LEFT JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            LEFT JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.is_hypothetical = 1
              AND (@schema IS NULL OR s.name = @schema)
            GROUP BY s.name, t.name, i.name, i.index_id
            ORDER BY s.name, t.name, i.name;
            """);
        hypotheticalCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        var hypotheticalIndexes = QueryToRows(hypotheticalCmd);

        using var unusedCmd = CreateCommand(conn, """
            SELECT
                s.name AS schema_name,
                t.name AS table_name,
                i.name AS index_name,
                COALESCE(us.user_seeks, 0) AS user_seeks,
                COALESCE(us.user_scans, 0) AS user_scans,
                COALESCE(us.user_lookups, 0) AS user_lookups,
                COALESCE(us.user_updates, 0) AS user_updates
            FROM sys.indexes i
            JOIN sys.tables t ON t.object_id = i.object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            LEFT JOIN sys.dm_db_index_usage_stats us
              ON us.database_id = DB_ID()
             AND us.object_id = i.object_id
             AND us.index_id = i.index_id
            WHERE i.type > 0
              AND i.is_hypothetical = 0
              AND i.is_primary_key = 0
              AND i.is_unique_constraint = 0
              AND (@schema IS NULL OR s.name = @schema)
              AND COALESCE(us.user_seeks, 0) = 0
              AND COALESCE(us.user_scans, 0) = 0
              AND COALESCE(us.user_lookups, 0) = 0
            ORDER BY s.name, t.name, i.name;
            """);
        unusedCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        var unusedIndexes = TryDmvSection(unusedCmd, "unused_indexes", unavailable);

        using var missingCmd = CreateCommand(conn, """
            SELECT
                OBJECT_SCHEMA_NAME(mid.object_id) AS schema_name,
                OBJECT_NAME(mid.object_id) AS table_name,
                migs.user_seeks,
                migs.user_scans,
                migs.avg_total_user_cost,
                migs.avg_user_impact,
                mid.equality_columns,
                mid.inequality_columns,
                mid.included_columns
            FROM sys.dm_db_missing_index_group_stats migs
            JOIN sys.dm_db_missing_index_groups mig ON migs.group_handle = mig.index_group_handle
            JOIN sys.dm_db_missing_index_details mid ON mig.index_handle = mid.index_handle
            WHERE mid.database_id = DB_ID()
              AND (@schema IS NULL OR OBJECT_SCHEMA_NAME(mid.object_id) = @schema)
            ORDER BY (migs.avg_user_impact * (migs.user_seeks + migs.user_scans)) DESC;
            """);
        missingCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
        var missingIndexes = TryDmvSection(missingCmd, "missing_index_suggestions", unavailable);

        var visibility = Visibility(UnavailableNotes(unavailable, NoServerStateNote), unavailable.Any(u => u.Denied));
        if (unavailable.Count > 0) visibility["unavailable"] = unavailable;

        var result = new Dictionary<string, object?>
        {
            ["duplicate_indexes"] = JsonDocument.Parse(duplicateIndexes).RootElement,
            ["unused_indexes"] = unusedIndexes,
            ["missing_index_suggestions"] = missingIndexes,
            ["hypothetical_indexes"] = hypotheticalIndexes
        };
        if (hypotheticalIndexes.Count > 0) result["notes"] = new[] { HypotheticalIndexesNote };
        result["visibility"] = visibility;

        return JsonSerializer.Serialize(result);
    }

    /// <summary>
    /// Runs one section of a response that reads server-state DMVs or option views. A login without the
    /// permission used to fail the whole call, taking with it the sections that only read the catalog;
    /// now the section comes back null and says why. Any SQL error is caught, not only the permission
    /// ones: a restricted login has been seen to get 15562 here rather than the 300 the documentation
    /// leads one to expect. Each failure records whether it was a permission error, the one kind
    /// check_permissions can help with. An error that closed the connection is not caught: nothing after
    /// it could be read, and the call fails with that error rather than with the next command's
    /// complaint about a closed connection.
    /// </summary>
    internal static List<Dictionary<string, object?>>? TryDmvSection(
        SqlCommand cmd, string section, List<UnavailableSection> unavailable)
    {
        try
        {
            return QueryToRows(cmd);
        }
        catch (SqlException ex) when (cmd.Connection?.State == ConnectionState.Open)
        {
            unavailable.Add(UnavailableSection.From(section, ex));
            return null;
        }
    }

    public string GenerateDependencyDot(string? schema)
    {
        using var conn = OpenConnection();
        var probe = ProbeAccess(conn);

        var edges = new List<DependencyEdge>();
        using (var edgeCmd = CreateCommand(conn, DependencyEdgesSql(probe.ReadSqlDependencies)))
        {
            edgeCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
            using var reader = edgeCmd.ExecuteReader();
            while (reader.Read())
            {
                var edge = new DependencyEdge(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    NormalizeNodeKind(reader.GetString(3)),
                    reader.GetString(4),
                    reader.GetString(5),
                    NormalizeNodeKind(reader.GetString(6)));
                edges.Add(edge);
            }
        }

        var nodes = new Dictionary<string, DependencyNode>(StringComparer.OrdinalIgnoreCase);

        foreach (var edge in edges)
        {
            var fromId = BuildNodeId(edge.FromSchema, edge.FromObject);
            if (!nodes.ContainsKey(fromId))
                nodes[fromId] = new DependencyNode(fromId, edge.FromSchema, edge.FromObject, edge.FromKind);

            var toId = BuildNodeId(edge.ToSchema, edge.ToObject);
            if (!nodes.ContainsKey(toId))
                nodes[toId] = new DependencyNode(toId, edge.ToSchema, edge.ToObject, edge.ToKind);
        }

        using (var nodeCmd = CreateCommand(conn, """
            SELECT
                s.name AS schema_name,
                o.name AS object_name,
                o.type_desc AS object_type
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE o.type IN ('U','V','P','FN','IF','TF')
              AND (@schema IS NULL OR s.name = @schema)
            ORDER BY s.name, o.name;
            """))
        {
            nodeCmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);
            using var reader = nodeCmd.ExecuteReader();
            while (reader.Read())
            {
                var nodeSchema = reader.GetString(0);
                var nodeObject = reader.GetString(1);
                var nodeKind = NormalizeNodeKind(reader.GetString(2));
                var nodeId = BuildNodeId(nodeSchema, nodeObject);
                if (!nodes.ContainsKey(nodeId))
                    nodes[nodeId] = new DependencyNode(nodeId, nodeSchema, nodeObject, nodeKind);
            }
        }

        var orderedNodes = nodes.Values
            .OrderBy(n => n.Schema, StringComparer.OrdinalIgnoreCase)
            .ThenBy(n => n.Name, StringComparer.OrdinalIgnoreCase)
            .ToList();

        var orderedEdges = edges
            .OrderBy(e => e.FromSchema, StringComparer.OrdinalIgnoreCase)
            .ThenBy(e => e.FromObject, StringComparer.OrdinalIgnoreCase)
            .ThenBy(e => e.ToSchema, StringComparer.OrdinalIgnoreCase)
            .ThenBy(e => e.ToObject, StringComparer.OrdinalIgnoreCase)
            .ToList();

        var sb = new StringBuilder();
        sb.AppendLine("digraph dependencies {");
        sb.AppendLine("  rankdir=LR;");

        foreach (var node in orderedNodes)
        {
            var label = $"{node.Schema}.{node.Name}";
            sb.AppendLine($"  \"{EscapeDot(node.Id)}\" [label=\"{EscapeDot(label)}\", node_kind=\"{node.Kind.ToLowerInvariant()}\", shape=\"{GetDotShape(node.Kind)}\"];");
        }

        foreach (var edge in orderedEdges)
        {
            var fromId = BuildNodeId(edge.FromSchema, edge.FromObject);
            var toId = BuildNodeId(edge.ToSchema, edge.ToObject);
            sb.AppendLine($"  \"{EscapeDot(fromId)}\" -> \"{EscapeDot(toId)}\" [dependency_kind=\"{edge.DependencyKind.ToLowerInvariant()}\"];");
        }

        sb.AppendLine("}");

        return JsonSerializer.Serialize(new
        {
            format = "dot",
            graph_type = "digraph",
            nodes = orderedNodes.Select(n => new
            {
                id = n.Id,
                schema_name = n.Schema,
                object_name = n.Name,
                node_kind = n.Kind
            }),
            edges = orderedEdges.Select(e => new
            {
                dependency_kind = e.DependencyKind,
                from_node_id = BuildNodeId(e.FromSchema, e.FromObject),
                to_node_id = BuildNodeId(e.ToSchema, e.ToObject)
            }),
            dot = sb.ToString(),
            visibility = Visibility([SqlDependenciesNote(probe)])
        });
    }

    #endregion

    /// <summary>
    /// Executes a SELECT against a table or view.
    /// Builds the SQL internally: identifiers are validated and bracketed, and the free-text
    /// <paramref name="where"/> and <paramref name="orderBy"/> must parse as one boolean expression and
    /// one ORDER BY list (see <see cref="ClauseValidator"/>) before anything is sent, and hold no name
    /// that SQL Server reads as a refused system function, which is asked on the connection before the
    /// command is sent.
    /// </summary>
    public string QueryTable(
        string table,
        string? schema,
        string? columns,
        string? where,
        string? orderBy,
        int top,
        int skip,
        int maxRows,
        string? groupBy = null,
        string? aggregates = null,
        decimal? samplePercent = null)
    {
        if (top <= 0)
            throw new ToolInputException(
                $"'top' must be greater than zero; {top} was given.",
                "Omit it to take the default of 100.",
                new { top = 100 });

        if (skip < 0)
            throw new ToolInputException(
                $"'skip' cannot be negative; {skip} was given.",
                "Omit it to start from the first row.",
                new { skip = 0 });

        var topRequested = top;
        top = Math.Min(top, maxRows);

        // One row past the limit, purely to learn whether there are more. It is dropped before the
        // rows are returned; its only job is to make `truncated` truthful rather than a guess.
        var probeLimit = top + 1;

        ValidateIdentifier(table, nameof(table));
        var effectiveSchema = string.IsNullOrWhiteSpace(schema) ? null : schema;
        if (effectiveSchema is not null) ValidateIdentifier(effectiveSchema, nameof(schema));

        if (samplePercent is not null && (samplePercent <= 0 || samplePercent > 100))
            throw new ArgumentException("'sample_percent' must be between 0.01 and 100.", nameof(samplePercent));

        // The only free text in the command. Each must be the clause it stands for and nothing more,
        // or it could end that clause and stack a statement of its own.
        var whereNames = string.IsNullOrWhiteSpace(where) ? ClauseNames.None : ClauseValidator.RequireBooleanExpression(where);
        var orderByNames = string.IsNullOrWhiteSpace(orderBy) ? ClauseNames.None : ClauseValidator.RequireOrderByList(orderBy);

        var quotedTable = effectiveSchema is not null
            ? $"[{effectiveSchema}].[{table}]"
            : $"[{table}]";

        var groupColumns = ParseIdentifierList(groupBy, "group_by").Select(c => $"[{c}]").ToList();
        var aggregateExpressions = ParseAggregateExpressions(aggregates);

        string selectList;
        if (groupColumns.Count > 0 || aggregateExpressions.Count > 0)
        {
            var parts = new List<string>();
            parts.AddRange(groupColumns);
            parts.AddRange(aggregateExpressions);

            if (parts.Count == 0)
                throw new ArgumentException("At least one column or aggregate must be provided when grouping.");

            selectList = string.Join(", ", parts);
        }
        else
        {
            if (string.IsNullOrWhiteSpace(columns) || columns.Trim() == "*")
            {
                selectList = "*";
            }
            else
            {
                var cols = ParseIdentifierList(columns, "columns");
                selectList = string.Join(", ", cols.Select(c => $"[{c}]"));
            }
        }

        var effectiveOrderBy = orderBy;
        if (skip > 0 && string.IsNullOrWhiteSpace(effectiveOrderBy))
            effectiveOrderBy = "(SELECT NULL)";

        var sb = new StringBuilder();

        if (skip > 0)
            sb.Append($"SELECT {selectList} FROM {quotedTable}");
        else
            sb.Append($"SELECT TOP ({probeLimit}) {selectList} FROM {quotedTable}");

        var whereParts = new List<string>();
        if (!string.IsNullOrWhiteSpace(where))
            whereParts.Add($"({where})");

        if (samplePercent is not null)
            whereParts.Add($"ABS(CHECKSUM(NEWID())) % 10000 < {Math.Round(samplePercent.Value * 100, 0, MidpointRounding.AwayFromZero).ToString(CultureInfo.InvariantCulture)}");

        if (whereParts.Count > 0)
            sb.Append($" WHERE {string.Join(" AND ", whereParts)}");

        if (groupColumns.Count > 0)
            sb.Append($" GROUP BY {string.Join(", ", groupColumns)}");

        if (!string.IsNullOrWhiteSpace(effectiveOrderBy))
            sb.Append($" ORDER BY {effectiveOrderBy}");

        if (skip > 0)
            sb.Append($" OFFSET {skip} ROWS FETCH NEXT {probeLimit} ROWS ONLY");

        var sql = sb.ToString();
        ClauseValidator.RequireSingleSelect(sql);

        using var conn = OpenConnection();

        List<Dictionary<string, object?>> rows;
        var queried = new Dictionary<string, object?> { ["schema"] = effectiveSchema ?? "dbo", ["name"] = table };
        try
        {
            RefuseNamesReadAsRefusedFunctions(conn, ("where", whereNames), ("order_by", orderByNames));

            using var cmd = CreateCommand(conn, sql);
            rows = QueryToRows(cmd);
        }
        catch (SqlException ex)
        {
            // Naming the object matters: by this point the caller has supplied a table, a column
            // list, a WHERE and an ORDER BY, and the bare server message rarely says which was wrong.
            var hint = SqlErrorHint.For(ex);
            throw new ToolInputException(
                SqlErrorHint.Describe(ex, target: $"[{effectiveSchema ?? "dbo"}].[{table}]"),
                hint == SqlErrorHint.Unknown
                    ? "The 'where' and 'order_by' clauses are passed to SQL Server as written, so a typo in "
                      + "either surfaces here. Confirm the column names with get_table_schema."
                    : hint,
                null);
        }

        var truncated = rows.Count > top;
        if (truncated) rows.RemoveRange(top, rows.Count - top);

        DescribeQueriedTable(conn, quotedTable, queried);

        var envelope = new Dictionary<string, object?>
        {
            ["table"] = queried,
            ["row_count"] = rows.Count,
            // Whether rows were left behind. Without this a caller cannot tell a table of 2 rows
            // from the first 2 rows of a table of five million, and will state the first with
            // confidence.
            ["truncated"] = truncated,
            ["top_applied"] = top,
            ["skip"] = skip,
            ["max_query_rows"] = maxRows,
            ["rows"] = rows
        };

        // Only worth saying when the per-database ceiling actually overrode what was asked for.
        if (topRequested != top) envelope["top_requested"] = topRequested;

        return JsonSerializer.Serialize(envelope);
    }

    /// <summary>The most names compared in one round trip, under SQL Server's limit of 2,100 parameters.</summary>
    private const int NamesPerCheck = 2_000;

    /// <summary>
    /// Refuses the clauses when SQL Server reads a name in them as one of the system functions
    /// <see cref="ClauseValidator"/> refuses, however that name is spelled. Each name is compared with
    /// those functions' rows in sys.all_objects, whose names compare under the collation of their
    /// database: the connection's own, and that of every database a name in three parts points to. Why
    /// SQL Server has to be asked is in <see cref="ClauseValidator.ReadAsRefusedFunction"/>.
    /// </summary>
    /// <exception cref="ToolInputException">A name is read as a refused function.</exception>
    private void RefuseNamesReadAsRefusedFunctions(SqlConnection conn, params (string Parameter, ClauseNames Names)[] clauses)
    {
        var names = clauses.SelectMany(c => c.Names.Names).Distinct(StringComparer.Ordinal).ToList();
        if (names.Count == 0) return;

        var catalogs = EnterableDatabases(conn, clauses.SelectMany(c => c.Names.Databases).Distinct(StringComparer.Ordinal).ToList())
            .Select(database => $"[{database.Replace("]", "]]")}].sys.all_objects")
            .Prepend("sys.all_objects")
            .ToList();
        var refused = string.Join(", ", ClauseValidator.RefusedFunctionNames.Select(name => $"N'{name}'"));

        foreach (var chunk in names.Chunk(NamesPerCheck))
        {
            var values = string.Join(", ", chunk.Select((_, i) => $"({i}, @n{i})"));

            // One query per catalog, as a name compares under its own database's collation. The
            // parameters take the collation of the column they are compared with. The sys schema has
            // id 4 in every database.
            var sql = string.Concat(catalogs.Select(catalog => $"""
                SELECT TOP (1) i.ordinal, o.name
                FROM (VALUES {values}) AS i(ordinal, name)
                JOIN {catalog} AS o ON o.name = i.name
                WHERE o.schema_id = 4 AND o.name IN ({refused});

                """));

            using var cmd = CreateCommand(conn, sql);
            for (var i = 0; i < chunk.Length; i++)
                cmd.Parameters.Add(new SqlParameter($"@n{i}", SqlDbType.NVarChar, -1) { Value = chunk[i] });

            using var reader = cmd.ExecuteReader();
            do
            {
                if (!reader.Read()) continue;

                var name = chunk[reader.GetInt32(0)];
                var parameter = clauses.First(c => c.Names.Names.Contains(name)).Parameter;
                throw ClauseValidator.ReadAsRefusedFunction(parameter, name, reader.GetString(1));
            } while (reader.NextResult());
        }
    }

    /// <summary>
    /// The databases, among <paramref name="databases"/>, that exist and that the login may enter. A name in any
    /// other reaches nothing: SQL Server refuses the command that holds it, saying why, while asking that database's
    /// sys.all_objects would fail with an error about a name the caller never wrote.
    /// </summary>
    private List<string> EnterableDatabases(SqlConnection conn, List<string> databases)
    {
        var enterable = new List<string>();
        foreach (var chunk in databases.Chunk(NamesPerCheck))
        {
            var values = string.Join(", ", chunk.Select((_, i) => $"({i}, @d{i})"));
            using var cmd = CreateCommand(conn,
                $"SELECT i.ordinal FROM (VALUES {values}) AS i(ordinal, name) WHERE LEN(i.name) <= 128 AND HAS_DBACCESS(i.name) = 1;");
            for (var i = 0; i < chunk.Length; i++)
                cmd.Parameters.Add(new SqlParameter($"@d{i}", SqlDbType.NVarChar, -1) { Value = chunk[i] });

            using var reader = cmd.ExecuteReader();
            while (reader.Read()) enterable.Add(chunk[reader.GetInt32(0)]);
        }
        return enterable;
    }

    private static List<string> ParseIdentifierList(string? list, string parameterName = "identifier")
    {
        if (string.IsNullOrWhiteSpace(list))
            return new List<string>();

        RejectJsonShapedValue(list, parameterName, "Source, Name, ReferenceDate");

        var identifiers = list
            .Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .ToList();

        if (identifiers.Count == 0)
            throw new ToolInputException(
                $"'{parameterName}' contained only separators, so no column name could be read from it.",
                "Give one or more names separated by commas, or omit the parameter entirely.",
                new { columns = "Source, Name" });

        foreach (var identifier in identifiers)
            ValidateIdentifier(identifier, parameterName);

        return identifiers;
    }

    /// <summary>
    /// Catches the single most likely way to call these parameters wrong, and says so plainly.
    /// </summary>
    /// <remarks>
    /// Several parameters here take a comma-separated string. A caller that has not been told the
    /// type — and some MCP clients cannot represent an optional string, so they show the caller
    /// nothing at all — reaches for a JSON array, which is the obvious guess. Without this, that
    /// guess fails as "invalid identifier" and the caller has no way to work out why.
    /// </remarks>
    private static void RejectJsonShapedValue(string value, string parameterName, string example)
    {
        var trimmed = value.TrimStart();
        if (trimmed.Length == 0 || (trimmed[0] != '[' && trimmed[0] != '{'))
            return;

        var shown = value.Length > 80 ? value[..80] + "…" : value;
        throw new ToolInputException(
            $"'{parameterName}' looks like JSON: {shown}",
            $"'{parameterName}' is a plain comma-separated string, not a JSON array or object.",
            new Dictionary<string, string> { [parameterName] = example });
    }

    private static List<string> ParseAggregateExpressions(string? aggregates)
    {
        if (string.IsNullOrWhiteSpace(aggregates))
            return new List<string>();

        RejectJsonShapedValue(aggregates, "aggregates", "COUNT(*) AS Total, MAX(ReferenceDate) AS Ultima");

        var expressions = aggregates
            .Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .ToList();

        var result = new List<string>(expressions.Count);
        foreach (var expression in expressions)
        {
            var match = AggregatePattern.Match(expression.Trim());
            if (!match.Success)
                throw new ToolInputException(
                    $"'{expression}' is not a valid aggregate expression.",
                    "Write FUNC(column), optionally followed by AS alias, with FUNC one of "
                    + "COUNT, SUM, AVG, MIN or MAX. Only a bare column name is accepted inside the "
                    + "parentheses — an expression such as LEN(Name) or a CAST is not supported here.",
                    new { aggregates = "COUNT(*) AS Total, AVG(Close) AS Media" });

            var func = match.Groups["func"].Value.ToUpperInvariant();
            var col = match.Groups["col"].Value;
            var alias = match.Groups["alias"].Success ? match.Groups["alias"].Value : null;

            if (col != "*") ValidateIdentifier(col, "aggregate_column");
            if (alias is not null) ValidateIdentifier(alias, "aggregate_alias");

            var colSql = col == "*" ? "*" : $"[{col}]";
            var aliasSql = alias is null ? string.Empty : $" AS [{alias}]";
            result.Add($"{func}({colSql}){aliasSql}");
        }

        return result;
    }

    private static string BuildNodeId(string schema, string name)
        => $"{schema}.{name}";

    private static string NormalizeNodeKind(string objectType)
    {
        if (string.IsNullOrWhiteSpace(objectType))
            return "OTHER";

        return objectType.ToUpperInvariant() switch
        {
            "TABLE" or "USER_TABLE" => "TABLE",
            "VIEW" => "VIEW",
            "SQL_STORED_PROCEDURE" => "PROCEDURE",
            "SQL_SCALAR_FUNCTION" or "SQL_INLINE_TABLE_VALUED_FUNCTION" or "SQL_TABLE_VALUED_FUNCTION" => "FUNCTION",
            _ => "OTHER"
        };
    }

    private static string GetDotShape(string nodeKind)
        => nodeKind.ToUpperInvariant() switch
        {
            "TABLE" => "box",
            "VIEW" => "ellipse",
            "PROCEDURE" => "component",
            "FUNCTION" => "hexagon",
            _ => "oval"
        };

    private static string EscapeDot(string value)
        => value.Replace("\\", "\\\\").Replace("\"", "\\\"");

    private static void ValidateIdentifier(string value, string paramName)
    {
        if (IdentifierPattern.IsMatch(value)) return;

        RejectJsonShapedValue(value, paramName, "Source, Name");

        throw new ToolInputException(
            $"'{value}' is not a valid identifier for '{paramName}'.",
            "An identifier starts with a letter or underscore and continues with letters, digits or "
            + "_ $ #. Pass the bare name with no brackets, quotes or schema prefix — the schema goes "
            + "in its own parameter.",
            new { schema = "Feeder", table = "GenericSecurity" });
    }

    /// <summary>
    /// A column as the comparison sees it. <c>TypeDeclaration</c> is what a reader should look at —
    /// a diff reported as "500 vs 100" is unreadable next to "nvarchar(250) vs nvarchar(50)".
    /// </summary>
    private sealed record ColumnDef(
        string DataType,
        string TypeDeclaration,
        bool IsNullable,
        short MaxLength,
        byte Precision,
        byte Scale);
    private sealed record DependencyNode(string Id, string Schema, string Name, string Kind);
    private sealed record DependencyEdge(
        string DependencyKind,
        string FromSchema,
        string FromObject,
        string FromKind,
        string ToSchema,
        string ToObject,
        string ToKind);
    public static string CompareSchemas(
        SchemaReader source,
        SchemaReader target,
        string? sourceSchema,
        string? targetSchema)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(target);

        var sourceSnapshot = source.GetSchemaSnapshot(sourceSchema);
        var targetSnapshot = target.GetSchemaSnapshot(targetSchema);

        var sourceTables = sourceSnapshot.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
        var targetTables = targetSnapshot.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);

        var missingInTarget = sourceTables.Except(targetTables, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToList();
        var extraInTarget = targetTables.Except(sourceTables, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToList();

        var columnDiffs = new List<object>();
        foreach (var tableName in sourceTables.Intersect(targetTables, StringComparer.OrdinalIgnoreCase))
        {
            var srcCols = sourceSnapshot[tableName];
            var tgtCols = targetSnapshot[tableName];

            var srcColNames = srcCols.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
            var tgtColNames = tgtCols.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);

            var missingCols = srcColNames.Except(tgtColNames, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToList();
            var extraCols = tgtColNames.Except(srcColNames, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToList();

            var changedCols = new List<object>();
            foreach (var col in srcColNames.Intersect(tgtColNames, StringComparer.OrdinalIgnoreCase))
            {
                var s = srcCols[col];
                var t = tgtCols[col];
                if (!string.Equals(s.DataType, t.DataType, StringComparison.OrdinalIgnoreCase) ||
                    s.IsNullable != t.IsNullable ||
                    s.MaxLength != t.MaxLength ||
                    s.Precision != t.Precision ||
                    s.Scale != t.Scale)
                {
                    changedCols.Add(new
                    {
                        column_name = col,
                        source = s,
                        target = t
                    });
                }
            }

            if (missingCols.Count > 0 || extraCols.Count > 0 || changedCols.Count > 0)
            {
                columnDiffs.Add(new
                {
                    table_name = tableName,
                    missing_columns_in_target = missingCols,
                    extra_columns_in_target = extraCols,
                    changed_columns = changedCols
                });
            }
        }

        return JsonSerializer.Serialize(new
        {
            missing_tables_in_target = missingInTarget,
            extra_tables_in_target = extraInTarget,
            table_column_differences = columnDiffs
        });
    }

    private Dictionary<string, Dictionary<string, ColumnDef>> GetSchemaSnapshot(string? schema)
    {
        using var conn = OpenConnection();
        using var cmd = CreateCommand(conn, """
            SELECT
                s.name AS schema_name,
                t.name AS table_name,
                c.name AS column_name,
                tp.name AS data_type,
                c.is_nullable,
                c.max_length,
                c.precision,
                c.scale
            FROM sys.tables t
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            JOIN sys.columns c ON c.object_id = t.object_id
            JOIN sys.types tp ON tp.user_type_id = c.user_type_id
            WHERE (@schema IS NULL OR s.name = @schema)
            ORDER BY s.name, t.name, c.column_id;
            """);
        cmd.Parameters.AddWithValue("@schema", (object?)schema ?? DBNull.Value);

        var snapshot = new Dictionary<string, Dictionary<string, ColumnDef>>(StringComparer.OrdinalIgnoreCase);
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var fullTable = $"{reader.GetString(0)}.{reader.GetString(1)}";
            var column = reader.GetString(2);
            var dataType = reader.GetString(3);
            var maxLength = reader.GetInt16(5);
            var precision = reader.GetByte(6);
            var scale = reader.GetByte(7);

            var def = new ColumnDef(
                dataType,
                SqlTypeFormatter.Format(dataType, maxLength, precision, scale),
                reader.GetBoolean(4),
                maxLength,
                precision,
                scale);

            if (!snapshot.TryGetValue(fullTable, out var colMap))
            {
                colMap = new Dictionary<string, ColumnDef>(StringComparer.OrdinalIgnoreCase);
                snapshot[fullTable] = colMap;
            }

            colMap[column] = def;
        }

        return snapshot;
    }
}
