// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.ComponentModel;
using Elekto.Mcp.Sql.Configuration;
using Elekto.Mcp.Sql.Data;
using ModelContextProtocol.Server;

namespace Elekto.Mcp.Sql.Tools;

/// <summary>
/// MCP tools for SQL Server introspection and querying.
/// All operations are read-only.
/// </summary>
/// <remarks>
/// <para>
/// Optional parameters are declared as non-nullable types with a sentinel default (an empty string,
/// or zero) rather than as <c>string?</c> / <c>decimal?</c>. This looks like a stylistic quirk and is
/// not: a nullable parameter is published in the tool schema as the union type
/// <c>["string", "null"]</c>, and MCP clients that cannot represent a union collapse the whole
/// property to <c>{}</c> — no type, no description, no example. The caller is then told nothing at
/// all about a parameter it is expected to fill in, and guesses; guessing a JSON array where a
/// comma-separated string was wanted is the common outcome. A plain <c>{"type": "string"}</c>
/// survives every client, so the description reaches the caller that needs it.
/// </para>
/// <para>
/// Failures come back as content rather than as exceptions — see <see cref="ToolResponse"/> for why.
/// </para>
/// <para>
/// With no connection configured every tool still answers, with the steps to configure one; see
/// <see cref="ConnectionRegistry"/>.
/// </para>
/// </remarks>
[McpServerToolType]
public sealed class SqlTools
{
    private readonly ConnectionRegistry _connections;

    public SqlTools(ConnectionRegistry connections) => _connections = connections;

    private SchemaReader GetReader(string database)
    {
        var config = _connections.GetConfig();
        if (!config.Databases.TryGetValue(database, out var entry))
        {
            var available = string.Join(", ", config.Databases.Keys);
            throw new ToolInputException(
                $"No database named '{database}' is registered.",
                $"Registered databases are: {available}. Call list_databases to see them with their limits.",
                new { database = config.Databases.Keys.FirstOrDefault() ?? "your-database-name" });
        }
        return new SchemaReader(entry.ConnectionString, entry.DefaultTimeoutSeconds);
    }

    private int GetMaxRows(string database) =>
        _connections.GetConfig().Databases.TryGetValue(database, out var e) ? e.MaxQueryRows : 10_000;

    /// <summary>Empty means "not supplied"; the readers expect null for that.</summary>
    private static string? Optional(string value) =>
        string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    /// <summary>
    /// A value to look up, as written. Empty means "not supplied", but nothing is trimmed: spaces are part of
    /// a text value, and a value of spaces alone is how a caller reaches the empty string, which SQL Server
    /// compares equal to it.
    /// </summary>
    private static string? Verbatim(string value) => string.IsNullOrEmpty(value) ? null : value;

    [McpServerTool(Title = "List configured databases", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists the logical database names this server is configured to reach, with each one's row " +
        "limit and command timeout. Call it first: every other tool, starting with get_database_overview, " +
        "takes one of these names as its 'database' argument. It reads only the server's configuration and never connects to SQL " +
        "Server; when nothing is configured it answers ok: false with the file to create, where the " +
        "server looked and an example.")]
    public string list_databases() => ToolResponse.Guard(nameof(list_databases), () =>
    {
        var entries = _connections.GetConfig().Databases.Select(kv => new
        {
            name = kv.Key,
            max_query_rows = kv.Value.MaxQueryRows,
            default_timeout_seconds = kv.Value.DefaultTimeoutSeconds
        });
        return System.Text.Json.JsonSerializer.Serialize(entries);
    });

    [McpServerTool(Title = "Database overview", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Summarizes one database: real name, server and instance, connected login, counts of tables, " +
        "views, procedures, functions and schemas, and allocated size in MB. Use it after " +
        "list_databases to size up a database before exploring it; for the same figures per schema " +
        "use get_schema_summary. Counts cover only what the login can see: 'visibility.complete' is " +
        "false when SQL Server hides objects, and check_permissions then says which GRANT is missing.")]
    public string get_database_overview(
        [Description("Name of the database as registered in the configuration.")]
        string database)
        => ToolResponse.Guard(nameof(get_database_overview), () => GetReader(database).GetDatabaseOverview());

    [McpServerTool(Title = "Check login permissions", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Reports what the connected login can and cannot see in a database: identity, roles, " +
        "effective permissions, server version and, for each group of tools, whether it sees " +
        "everything ('complete'), only part ('partial') or nothing ('unavailable'), with the missing " +
        "permission and the GRANT that adds it in this server version's syntax. Also reports " +
        "'write_access', so an account meant to be read-only can be verified rather than assumed. " +
        "Call it when a listing looks short, a definition comes back hidden, get_database_overview " +
        "reports incomplete visibility, or a tool fails with a permission error: SQL Server leaves " +
        "out what a login cannot see without raising any error.")]
    public string check_permissions(
        [Description("Name of the database as registered in the configuration.")]
        string database)
        => ToolResponse.Guard(nameof(check_permissions), () => GetReader(database).CheckPermissions());

    [McpServerTool(Title = "List schemas", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists the user schemas of a database with their owners, leaving out system schemas; a schema " +
        "with a description (MS_Description) carries it. Use it to learn the names the 'schema' filter of the other tools accepts; for object counts and " +
        "sizes per schema use get_schema_summary instead.")]
    public string list_schemas(
        [Description("Name of the database as registered in the configuration.")] string database)
        => ToolResponse.Guard(nameof(list_schemas), () => GetReader(database).ListSchemas());

    [McpServerTool(Title = "List tables", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists user tables with schema, approximate row count, data and index size in MB, creation and " +
        "modification dates and, for a table that has one, its description (MS_Description, the first 500 " +
        "characters; get_table_schema returns it whole). Use it to find tables by name or schema and to spot the " +
        "large ones; to find tables by a column they hold use find_columns, and for one table's " +
        "columns and keys use get_table_schema. Narrow large databases with schema and name_pattern.")]
    public string list_tables(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Filter by table name. A pattern without % matches anywhere in the name, so " +
                     "'Security' finds GenericSecurity; add % yourself for a prefix or suffix match, " +
                     "as in 'Anbima%'. Empty means every table.")]
        string name_pattern = "")
        => ToolResponse.Guard(nameof(list_tables),
            () => GetReader(database).ListTables(Optional(schema), Optional(name_pattern)));

    [McpServerTool(Title = "Table structure", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the full structure of one table or view: first, in 'table', its description (the " +
        "MS_Description extended property, null when there is none) and its other extended properties; " +
        "then columns with an unambiguous type_declaration (such as 'nvarchar(250)'), max_length_chars, " +
        "every extended property, computed-column definitions and whether they are persisted; plus primary " +
        "key, foreign keys, check and unique constraints, and indexes with key column order and declared key " +
        "width, leaving hypothetical ones to get_index_health. Call it before query_table to learn what the " +
        "table is for and the exact column names and types; for a view's SQL text use " +
        "get_view_definition. max_length is the raw sys.columns value in BYTES, so reason about text " +
        "length with type_declaration or max_length_chars.")]
    public string get_table_schema(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Table name, bare, with no schema prefix. Example: 'GenericSecurity'")]
        string table,
        [Description("Table schema. Empty searches every schema; when several hold the name, the call is " +
                     "refused and the error names them. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_table_schema),
            () => GetReader(database).GetTableSchema(table, Optional(schema)));

    [McpServerTool(Title = "Find columns by name", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Finds every table and, by default, every view holding a column whose name matches a pattern, " +
        "with each column's type_declaration and nullability. Use it to answer 'which objects have " +
        "this column?' before a rename, a widening or an impact review; to find objects by their own " +
        "name use list_tables or list_views.")]
    public string find_columns(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Part of a column name. A pattern without % matches anywhere in the name, so " +
                     "'Date' finds ReferenceDate and AuxDate; add % yourself for a prefix or suffix " +
                     "match, as in 'Aux%'. Example: 'ReferenceDate'")]
        string column_pattern,
        [Description("Restrict to one schema. Empty means every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Include views as well as tables. True by default.")]
        bool include_views = true)
        => ToolResponse.Guard(nameof(find_columns),
            () => GetReader(database).FindColumns(column_pattern, Optional(schema), include_views));

    [McpServerTool(Title = "List views", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists user views with their schema and, for a view that has one, its description (MS_Description, " +
        "the first 500 characters; get_view_definition returns it whole). Use it to find views by name or schema; for a view's " +
        "columns and SQL text use get_view_definition, and for tables use list_tables. Narrow large " +
        "databases with schema and name_pattern.")]
    public string list_views(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Filter by view name. A pattern without % matches anywhere in the name; add % " +
                     "yourself for a prefix or suffix match. Empty means every view.")]
        string name_pattern = "")
        => ToolResponse.Guard(nameof(list_views),
            () => GetReader(database).ListViews(Optional(schema), Optional(name_pattern)));

    [McpServerTool(Title = "View definition", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the CREATE VIEW text of one view together with its description (MS_Description, null " +
        "when there is none) and its columns, in the same detail as get_table_schema. Use it to see how " +
        "a view derives its data; for the objects it reads from use get_dependency_graph. A view the login can see but not read comes back with definition " +
        "null and definition_visible false, which check_permissions explains.")]
    public string get_view_definition(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("View name, bare, with no schema prefix.")]
        string view,
        [Description("View schema. Empty searches every schema; when several hold the name, the call is " +
                     "refused and the error names them. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_view_definition),
            () => GetReader(database).GetViewDefinition(view, Optional(schema)));

    [McpServerTool(Title = "List stored procedures", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists the user stored procedures the login can see, with line count, join count and number " +
        "of referenced objects as rough complexity metrics and, for a procedure that has one, its " +
        "description (MS_Description, the first 500 characters). Use it to find procedures and pick the " +
        "complex ones, narrowing large databases with schema and name_pattern; for one procedure's text " +
        "use get_procedure_definition. definition_visible is " +
        "false, and the metrics null, for a procedure whose text is hidden from the login; " +
        "referenced_object_count is null when the login cannot read dependencies. SQL Server leaves " +
        "out procedures the login has no permission on without an error: get_database_overview says " +
        "whether that happens, check_permissions why.")]
    public string list_procedures(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Filter by procedure name. A pattern without % matches anywhere in the name; add % " +
                     "yourself for a prefix or suffix match. Empty means every procedure.")]
        string name_pattern = "")
        => ToolResponse.Guard(nameof(list_procedures),
            () => GetReader(database).ListProcedures(Optional(schema), Optional(name_pattern)));

    [McpServerTool(Title = "Stored procedure definition", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the CREATE PROCEDURE text of one stored procedure, with its description (MS_Description, " +
        "null when there is none) and other extended properties. Use it to read or review a " +
        "procedure found with list_procedures; this server never executes procedures. A procedure the " +
        "login can see but not read comes back with definition null and definition_visible false.")]
    public string get_procedure_definition(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Stored procedure name, bare, with no schema prefix.")]
        string procedure,
        [Description("Procedure schema. Empty searches every schema and returns each procedure of that name, with " +
                     "its schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_procedure_definition),
            () => GetReader(database).GetProcedureDefinition(procedure, Optional(schema)));

    [McpServerTool(Title = "List user functions", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists the user-defined functions the login can see (scalar, inline table-valued and " +
        "multi-statement table-valued), with the same complexity metrics, descriptions and visibility " +
        "flags as list_procedures. Use it to find functions, narrowing large databases with schema and " +
        "name_pattern; for one function's text use get_function_definition. SQL Server leaves out functions the login has no permission on " +
        "without an error: get_database_overview says whether that happens, check_permissions why.")]
    public string list_functions(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Filter by function name. A pattern without % matches anywhere in the name; add % " +
                     "yourself for a prefix or suffix match. Empty means every function.")]
        string name_pattern = "")
        => ToolResponse.Guard(nameof(list_functions),
            () => GetReader(database).ListFunctions(Optional(schema), Optional(name_pattern)));

    [McpServerTool(Title = "User function definition", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the CREATE FUNCTION text of one user-defined function, with its description " +
        "(MS_Description, null when there is none) and other extended properties. Use it to read or review a " +
        "function found with list_functions; this server never executes functions. A function the " +
        "login can see but not read comes back with definition null and definition_visible false.")]
    public string get_function_definition(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Function name, bare, with no schema prefix.")]
        string function,
        [Description("Function schema. Empty searches every schema and returns each function of that name, with " +
                     "its schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_function_definition),
            () => GetReader(database).GetFunctionDefinition(function, Optional(schema)));

    [McpServerTool(Title = "Query a table or view", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Runs a SELECT on one table or view, with optional column list, filter, ordering, grouping, " +
        "aggregates (COUNT, SUM, AVG, MIN, MAX), pagination and random sampling, and returns the rows " +
        "in an object with row_count and a measured 'truncated' flag, so a short result is never " +
        "mistaken for a complete one. Rows are capped by the database's max_query_rows. When the table has " +
        "a description (MS_Description), 'table' carries it, cut at 500 characters: read it before the rows, " +
        "as it may say what they are not. Call get_table_schema first for exact column names; for null ratios, distinct counts and frequent " +
        "values use get_data_profile instead of paging through rows. Reads actual data; never runs " +
        "INSERT, UPDATE, DELETE or procedures.")]
    public string query_table(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Table or view name, bare, with no schema prefix. Example: 'GenericSecurity'")]
        string table,
        [Description("Table/view schema. Empty means dbo. Example: 'Feeder'")]
        string schema = "",
        [Description("Columns as ONE comma-separated string, not a JSON array. " +
                     "Example: 'ReferenceDate, Source, Close'. Empty or '*' returns every column. " +
                     "Reserved words need no quoting or brackets.")]
        string columns = "",
        [Description("WHERE clause without the WHERE keyword: one boolean expression, which may call " +
                     "functions and hold subqueries. Comments, ';', a second statement, tables on a linked " +
                     "server and system functions that read server files are refused. " +
                     "Example: \"Source = 'BDS' AND ReferenceDate >= '2026-01-01'\"")]
        string where = "",
        [Description("ORDER BY list without the ORDER BY keywords: columns or expressions separated by " +
                     "commas, each optionally followed by ASC or DESC. Example: 'ReferenceDate DESC, Name'")]
        string order_by = "",
        [Description("Maximum number of rows to return (default 100, capped by the per-database limit).")]
        int top = 100,
        [Description("Number of rows to skip before returning results (for pagination, default 0).")]
        int skip = 0,
        [Description("GROUP BY columns as ONE comma-separated string. Example: 'Source, Name'")]
        string group_by = "",
        [Description("Aggregates as ONE comma-separated string of FUNC(column) [AS alias], with FUNC " +
                     "one of COUNT, SUM, AVG, MIN, MAX. Only a bare column name is allowed inside the " +
                     "parentheses. Example: 'COUNT(*) AS Total, MAX(ReferenceDate) AS Ultima'")]
        string aggregates = "",
        [Description("Random sampling percentage, from 0.01 to 100. Zero (the default) means no sampling.")]
        decimal sample_percent = 0)
        => ToolResponse.Guard(nameof(query_table), () => GetReader(database).QueryTable(
            table,
            Optional(schema),
            Optional(columns),
            Optional(where),
            Optional(order_by),
            top,
            skip,
            GetMaxRows(database),
            Optional(group_by),
            Optional(aggregates),
            sample_percent > 0 ? sample_percent : null));

    [McpServerTool(Title = "Schema summary", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Summarizes each schema of a database: counts of tables, views, procedures and functions, " +
        "approximate rows and estimated data and index size. Use it to see where a database's weight " +
        "lies before exploring or planning a refactoring; for whole-database totals use " +
        "get_database_overview, and for the tables of one schema use list_tables.")]
    public string get_schema_summary(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_schema_summary), () => GetReader(database).GetSchemaSummary(Optional(schema)));

    [McpServerTool(Title = "Dependency graph", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the dependency edges between database objects as data: foreign keys between tables, " +
        "and references among views, procedures and functions. Use it to analyze dependencies " +
        "programmatically; for a diagram use generate_dependency_dot, and for what references one " +
        "table use get_table_usage. Fails, saying so, when the login cannot read " +
        "sys.sql_expression_dependencies; without VIEW DEFINITION the module edges cover only modules " +
        "the login can read.")]
    public string get_dependency_graph(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_dependency_graph), () => GetReader(database).GetDependencyGraph(Optional(schema)));

    [McpServerTool(Title = "Table usage", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists everything that references one table: foreign keys to and from it, and the views, " +
        "procedures and functions whose code uses it. Use it for impact analysis before changing a " +
        "table; for the dependency graph of the whole database use get_dependency_graph. " +
        "sql_module_usage is null when the login cannot read dependencies, and 'visibility' says when " +
        "the list may be incomplete.")]
    public string get_table_usage(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Table name, bare, with no schema prefix.")]
        string table,
        [Description("Table schema. Empty searches every schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_table_usage), () => GetReader(database).GetTableUsage(table, Optional(schema)));

    [McpServerTool(Title = "Profile column data", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Profiles the columns of one table or view: null ratio, distinct count, minimum, maximum and " +
        "most frequent values. Use it to learn how data is distributed without paging through rows " +
        "with query_table. It reads actual row values and scans the table, so on a large table it can " +
        "take a while; limit it to the columns you need. A column whose values SQL Server cannot compare " +
        "(xml, json, vector, text, image, spatial) has only its rows and nulls counted, and one it cannot " +
        "convert to text (rowversion) its distinct values too; the other fields are then null, and the " +
        "column's 'unavailable' names them and says why.")]
    public string get_data_profile(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Table name, bare, with no schema prefix.")]
        string table,
        [Description("Table schema. Empty means dbo. Example: 'Feeder'")]
        string schema = "",
        [Description("Columns to profile as ONE comma-separated string, not a JSON array. " +
                     "Example: 'Source, Name'. Empty profiles every column.")]
        string columns = "",
        [Description("Top frequent values to return per column (default 5).")]
        int top_values = 5)
        => ToolResponse.Guard(nameof(get_data_profile),
            () => GetReader(database).GetDataProfile(table, Optional(schema), Optional(columns), top_values));

    [McpServerTool(Title = "Index health", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Reports index health by schema: duplicate index candidates, unused indexes, missing-index " +
        "suggestions, and hypothetical indexes, which the Database Engine Tuning Advisor leaves behind and " +
        "no query uses. Two B-tree indexes are duplicates with the same keys in the same order, in the same " +
        "directions or all reversed, the same included columns in any order and the same filter; each pair " +
        "says whether each index is unique and whether it is clustered, and indexes behind primary keys and " +
        "unique constraints are not compared. Use it when reviewing indexing or slow queries; for one " +
        "table's indexes use get_table_schema. Unused and missing indexes come from server DMVs, which reset when SQL " +
        "Server restarts; without VIEW SERVER STATE they come back null and 'visibility.unavailable' " +
        "says why, while duplicates and hypothetical indexes are still reported.")]
    public string get_index_health(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(get_index_health), () => GetReader(database).GetIndexHealth(Optional(schema)));

    [McpServerTool(Title = "Table statistics and histogram", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists the optimizer statistics of one table or indexed view: for each, its columns, when it was last " +
        "updated, rows and rows sampled, modifications since then and how many remain before an automatic " +
        "update (null for NORECOMPUTE, with automatic updates off, for hypothetical indexes, and for " +
        "incremental or never-built statistics). With 'statistic', also that statistic's histogram and density vector; " +
        "with 'value', where that value falls in the histogram, and only the steps around it. Use it when an " +
        "estimate looks wrong or a plan changed, to see what the optimizer was told about the data without " +
        "reading it; for the real distribution use get_data_profile, which scans the table, and for the " +
        "settings that decide automatic updates use get_optimizer_settings. The contents need SELECT on the " +
        "table; each statistic says whether the login could read them.")]
    public string get_table_statistics(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Table or indexed view name, bare, with no schema prefix. Example: 'GenericSecurity'")]
        string table,
        [Description("Table schema. Empty searches every schema, and fails naming them when the name exists " +
                     "in more than one. Example: 'Feeder'")]
        string schema = "",
        [Description("Name of one statistic, as this tool lists it, to also return its histogram and density " +
                     "vector. Empty returns the list only. Example: 'IX_Price_ReferenceDate'")]
        string statistic = "",
        [Description("A value of the statistic's first column, to see where it falls in the histogram: on a " +
                     "step, inside one, below the first or above the last. Needs 'statistic'. Write dates in " +
                     "ISO 8601 and binary in 0x hexadecimal. It is taken as written, spaces included, so in a " +
                     "text column ' ' finds the empty string. A value the conversion to the column's type would " +
                     "change (text too long for it, more decimal places than it keeps, a time finer than it " +
                     "holds) is refused rather than looked up as another. Example: '2026-11-27'")]
        string value = "")
        => ToolResponse.Guard(nameof(get_table_statistics),
            () => GetReader(database).GetTableStatistics(table, Optional(schema), Optional(statistic), Verbatim(value)));

    [McpServerTool(Title = "Settings that change query plans", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Reports the settings that change how SQL Server compiles queries in one database: the compatibility " +
        "level and the cardinality estimator it implies, automatic and asynchronous statistics updates, forced " +
        "parameterization, every database scoped configuration (MAXDOP, LEGACY_CARDINALITY_ESTIMATION, " +
        "PARAMETER_SNIFFING and the rest) with whether it is the default, the Query Store state, and on the " +
        "server max degree of parallelism, cost threshold for parallelism and the global trace flags. Use it " +
        "when a plan changed, or differs between two servers; for one table's statistics use " +
        "get_table_statistics. A section that cannot be read comes back null, and 'visibility' says why.")]
    public string get_optimizer_settings(
        [Description("Name of the database as registered in the configuration.")]
        string database)
        => ToolResponse.Guard(nameof(get_optimizer_settings), () => GetReader(database).GetOptimizerSettings());

    [McpServerTool(Title = "Query Store regressions and plan changes", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Finds the queries that got slower or heavier, vary the most or changed plan, from the Query Store: it " +
        "compares each query's recent window with the days before it, as SSMS's Regressed Queries and Queries " +
        "With High Variation reports do, and returns per query the executions and the average and maximum of " +
        "the metric in each window, their ratio, the plans used in each window, whether the dominant plan " +
        "changed, the plans compiled in the recent window and the aborted or failed executions in it. The " +
        "variants of a parameter-sensitive query (SQL Server 2022+) count under it. Use it first when a query " +
        "or a process got slow; for one query's full history use get_query_store_history, and to find a query " +
        "by its text or procedure use find_query_store_queries. Needs VIEW DATABASE STATE (2022+: VIEW " +
        "DATABASE PERFORMANCE STATE), which VIEW SERVER STATE implies.")]
    public string list_query_store_regressions(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Hours in the recent window, which ends now (default 24). A Query Store interval that " +
                     "straddles its start counts as recent.")]
        int recent_hours = 24,
        [Description("Days before the recent window to compare it with (default 7).")]
        int history_days = 7,
        [Description("What to compare: 'duration' (default), 'cpu', 'logical_reads' or 'physical_reads'. " +
                     "Duration and CPU come in milliseconds, reads in 8 KB pages.")]
        string metric = "duration",
        [Description("Fewest executions a query needs in the recent window, and for 'regression' in the " +
                     "history window too, to be listed (default 2).")]
        int min_executions = 2,
        [Description("'regression' (default): the queries whose average for the metric rose against the " +
                     "history window, worst first by how much more of it their recent executions used in total " +
                     "(time for duration and CPU, pages for reads); 'variation': the least stable over both " +
                     "windows; 'plan_count': the queries that used more than one plan.")]
        string order_by = "regression",
        [Description("Most queries to return (default 20, at most 100).")]
        int top = 20)
        => ToolResponse.Guard(nameof(list_query_store_regressions), () => GetReader(database).ListQueryStoreRegressions(
            recent_hours, history_days, Optional(metric) ?? "duration", min_executions, Optional(order_by) ?? "regression", top));

    [McpServerTool(Title = "Find queries in the Query Store", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Finds Query Store queries by part of their text or by the procedure, function or trigger that runs " +
        "them; with neither, the ones that took the most time in the window. Returns each one's query_id, the " +
        "first 300 characters of its text, its number of plans, its executions in the window with their total " +
        "and average duration, CPU and logical reads, maximum duration and failed executions, and its last " +
        "execution. The variants of a parameter-sensitive query (SQL Server 2022+) count under it. Use it to " +
        "get the query_id that " +
        "get_query_store_history takes; to find what got slower use list_query_store_regressions. Needs VIEW " +
        "DATABASE STATE (2022+: VIEW DATABASE PERFORMANCE STATE), which VIEW SERVER STATE implies.")]
    public string find_query_store_queries(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Part of the query text, matched anywhere in it as written: brackets, % and _ are " +
                     "plain characters, so a fragment copied from a query_text finds it. At most 1000 " +
                     "characters. Empty means any text. Example: '[dbo].[GenericSecurity]'")]
        string text_pattern = "",
        [Description("Procedure, function or trigger whose statements to list, bare, with no schema prefix. " +
                     "Empty means any query, inside a module or not. Example: 'LoadPrices'")]
        string object_name = "",
        [Description("Schema of object_name, which it needs. Empty searches every schema. Example: 'Feeder'")]
        string schema = "",
        [Description("Days back to add up executions and time over (default 7).")]
        int days = 7,
        [Description("Most queries to return (default 20, at most 100).")]
        int top = 20)
        => ToolResponse.Guard(nameof(find_query_store_queries), () => GetReader(database).FindQueryStoreQueries(
            Optional(text_pattern), Optional(object_name), Optional(schema), days, top));

    [McpServerTool(Title = "Query Store history of one query", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Returns the Query Store history of one query: its text (the first 4000 characters); the SET options " +
        "it compiled with, such as ARITHABORT, which explain a query fast in SSMS and slow in the application; " +
        "its plans (the 20 that ran most in the window, when it has more) with when each was first and last " +
        "compiled and whether it is forced; and, per plan and per day, hour or Query Store interval, the " +
        "executions (aborted and failed ones included, and also counted apart), average and maximum duration, " +
        "average CPU, logical and physical reads, average and maximum DOP, and average rows, memory and " +
        "tempdb, plus each plan's waits by category over the whole window. Use it with a " +
        "query_id from list_query_store_regressions or find_query_store_queries; to see what a plan does use " +
        "get_query_plan_summary with its plan_id. The Query Store keeps each plan's first and last compile " +
        "time, not every recompilation.")]
    public string get_query_store_history(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Query Store query id, from list_query_store_regressions or find_query_store_queries.")]
        long query_id,
        [Description("Days back to cover (default 7).")]
        int days = 7,
        [Description("One row per plan and per 'day' (default), 'hour' or 'interval', the Query Store's own " +
                     "interval. Rows are capped at 400, the newest kept.")]
        string granularity = "day")
        => ToolResponse.Guard(nameof(get_query_store_history), () => GetReader(database).GetQueryStoreHistory(
            query_id, days, Optional(granularity) ?? "day"));

    [McpServerTool(Title = "Find statements in the plan cache", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Lists this database's statements in SQL Server's plan cache, leaving out the queries this server sends to read " +
        "the cache and the sessions, " +
        "with what their runs cost since each plan was cached: per statement, when its plan was compiled and how many " +
        "times (plan_generation_num), its last run, executions, total, average, maximum and last duration, CPU and " +
        "logical reads, physical reads, rows, degree of parallelism, memory grant and spills, the query and plan hashes, " +
        "the first 300 characters of the statement, and the plan_handle with the statement's offsets, which " +
        "get_query_plan_summary takes. With object_name, the statements of that procedure, function or trigger, the " +
        "variants SQL Server 2022+ keeps of a parameter-sensitive one included, and the totals SQL Server keeps for a " +
        "procedure, scalar function or trigger. Use it when a query " +
        "is slow and the Query Store is off, as it is by default before SQL Server 2022, or to see the plan in use now. " +
        "The cache keeps no history: a plan evicted, recompiled or lost to a restart takes its figures with it, so where " +
        "the Query Store is on use find_query_store_queries and get_query_store_history for what changed over days. " +
        "Needs VIEW SERVER STATE (2022+: VIEW SERVER PERFORMANCE STATE).")]
    public string find_cached_queries(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Part of the statement's text, matched anywhere in it as written: brackets, % and _ are plain " +
                     "characters, so a fragment copied from a statement_text finds it. At most 1000 characters. " +
                     "Empty means any text. Example: '[dbo].[GenericSecurity]'")]
        string text_pattern = "",
        [Description("Procedure, function or trigger whose statements to list, bare, with no schema prefix; the answer " +
                     "then adds, for a procedure, scalar function or trigger, its own totals in module_stats. Empty means " +
                     "any statement, inside a module or not. " +
                     "Example: 'AutoRegisterEquity'")]
        string object_name = "",
        [Description("Schema of object_name, which it needs. Empty searches every schema. Example: 'AutoRegister'")]
        string schema = "",
        [Description("'duration' (default): the most total time since the plan was cached; 'cpu', 'logical_reads' or " +
                     "'physical_reads': the most of that in total; 'executions': the most run; 'avg_duration': the " +
                     "slowest execution on average; 'recompiles': the highest plan_generation_num; 'newest': the plans " +
                     "compiled most recently.")]
        string order_by = "duration",
        [Description("Most statements to return (default 20, at most 100).")]
        int top = 20)
        => ToolResponse.Guard(nameof(find_cached_queries), () => GetReader(database).FindCachedQueries(
            Optional(text_pattern), Optional(object_name), Optional(schema), Optional(order_by) ?? "duration", top));

    [McpServerTool(Title = "Requests running now and who blocks them", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Shows what runs in this database now: each request of a user session but this tool's own, with its status, " +
        "command, start and elapsed time, CPU and reads, the current wait and the resource it waits on (for a parallel " +
        "request, the blocked worker's), with the table and index where the catalog names them, the session blocking " +
        "it, open transactions and when the oldest began, degree of parallelism, memory grant, the procedure and the " +
        "current statement (300 characters), query_hash, and the plan_handle with the statement's offsets for " +
        "get_query_plan_summary; plus each chain of blocking up to its head, the session that blocks without being " +
        "blocked, which can be idle with a transaction left open, or in another database, with the last batch it sent. " +
        "Use it when something is slow or stuck right now; for what ran before use find_cached_queries or the Query " +
        "Store tools, such as find_query_store_queries. It shows other sessions' login, host name, program and SQL text, " +
        "which can carry literal values. Needs VIEW SERVER STATE (2022+: VIEW SERVER PERFORMANCE STATE): without it SQL " +
        "Server shows a login its own session alone, so the call fails, naming the GRANT that adds it or the DENY that " +
        "refuses it, rather than report nothing running.")]
    public string get_active_requests(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Most requests to list, the longest running first (default 50, at most 200). The blocking chains " +
                     "cover every request of the database, whatever the limit.")]
        int top = 50)
        => ToolResponse.Guard(nameof(get_active_requests), () => GetReader(database).GetActiveRequests(top));

    [McpServerTool(Title = "Execution plan summary", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Summarizes one execution plan instead of returning its XML, which can run to hundreds of thousands of " +
        "characters: a Query Store plan by plan_id, or a plan in the plan cache by plan_handle, whole or the one " +
        "statement its offsets pick out. Per statement (an IF or WHILE condition and each cursor operation count as " +
        "one): estimated rows and cost, cardinality estimator version, whether the plan is parallel and why " +
        "not when it is serial, memory grant, the parameter values the plan was compiled for, the statistics the " +
        "optimizer used with their last update and modifications, the warnings, each with the operator it is " +
        "on (implicit conversions, missing statistics or join predicates), missing-index suggestions, and the " +
        "operators as a compact tree with object, index, seek, scan or lookup, predicates and join keys, " +
        "estimated rows and share of the cost. Query Store and cached plans are estimated plans, so nothing " +
        "measured at run time, such as spills, is in them. Use it with a plan_id from get_query_store_history or " +
        "list_query_store_regressions, or a plan_handle from find_cached_queries or get_active_requests, and compare " +
        "two plans of a query by summarizing each; for the statistics themselves use get_table_statistics. A " +
        "plan_handle needs VIEW SERVER STATE (2022+: VIEW SERVER PERFORMANCE STATE).")]
    public string get_query_plan_summary(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Query Store plan id, from get_query_store_history or list_query_store_regressions. 0 (default) " +
                     "when plan_handle is given instead.")]
        long plan_id = 0,
        [Description("A plan in the plan cache, as find_cached_queries or get_active_requests write its plan_handle: 0x " +
                     "and hexadecimal digits. Empty when plan_id is given instead. A plan the cache has dropped since is " +
                     "reported as gone; those tools give the handle of the plan in use now.")]
        string plan_handle = "",
        [Description("With plan_handle, where the statement starts in its batch, as find_cached_queries or " +
                     "get_active_requests return it, to summarize that statement alone, with its statement_end_offset. " +
                     "Leave it at 0, and statement_end_offset at -1, for every statement of the plan.")]
        int statement_start_offset = 0,
        [Description("With plan_handle, where the statement ends, as those tools return it with statement_start_offset. " +
                     "-1 (the default) goes only with statement_start_offset 0: both mean every statement of the plan.")]
        int statement_end_offset = -1,
        [Description("Number of one statement to return alone, its statement_number. 0 (default) returns every " +
                     "statement, or the 20 costliest, with statement_index listing them all, when there are more.")]
        int statement = 0,
        [Description("How many of the costliest operators to keep per statement (default 40, at most 200). " +
                     "Every operator above them comes too, so that the tree reads from the root, and " +
                     "operators_shown can exceed this.")]
        int max_operators = 40)
        => ToolResponse.Guard(nameof(get_query_plan_summary), () => GetReader(database).GetQueryPlanSummary(
            plan_id, Optional(plan_handle), statement_start_offset, statement_end_offset, statement, max_operators));

    [McpServerTool(Title = "Estimated plan of a procedure or a query", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Compiles a stored procedure for the parameter values given, or one SELECT, under SET SHOWPLAN_XML ON, and " +
        "summarizes the plan SQL Server would use now, as get_query_plan_summary does for a Query Store plan: per " +
        "statement the estimated rows, cost and share of the whole, parallelism, the compiled parameter values, the " +
        "statistics used, warnings, missing indexes and the costliest operators. Nothing runs (but for a deterministic " +
        "CLR function with constant arguments, which SQL Server evaluates while compiling), and the plan is neither " +
        "cached nor recorded by the Query Store; but compiling creates missing statistics and updates stale ones, as " +
        "running would (with AUTO_UPDATE_STATISTICS_ASYNC the update is queued), and the answer names any it changed. " +
        "When the procedure already has a plan in the plan cache, SQL Server returns that plan, compiled for the values " +
        "of the run that cached it, and the answer says so (plan_from_cache). " +
        "Use it to see the plan a procedure gets for given values, or how a rewrite or a hint changes a statement; for " +
        "the plans that actually ran use get_query_store_history and get_query_plan_summary. A procedure that fills a " +
        "temporary table with SELECT ... INTO and then reads it cannot be compiled without running: pass its " +
        "statements in 'query' instead. Statements reading a temporary table or table variable are estimated as if it " +
        "were empty, dynamic SQL is not compiled, and a CLR procedure has no plan to compile. Needs SHOWPLAN on the " +
        "database, plus EXECUTE on the procedure or " +
        "SELECT on what the query reads.")]
    public string get_estimated_plan(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Stored procedure to compile, bare, with no schema prefix: every statement of it is compiled for " +
                     "the values in 'parameters'. Leave empty to compile 'query' instead. Example: 'AutoRegisterEquity'")]
        string procedure = "",
        [Description("Schema of 'procedure'. Empty searches every schema, and fails naming them when the name exists " +
                     "in more than one. Example: 'AutoRegister'")]
        string schema = "",
        [Description("The procedure's values as they follow its name in an EXEC, by name or in order: " +
                     "\"@referenceDate = '2026-11-27', @registerType = 'e'\". Literals only (text and dates in quotes, " +
                     "numbers, 0x binary, NULL, DEFAULT; a text parameter takes only a value in quotes, since EXEC " +
                     "would pass 007 as '7'); each is converted to its parameter's declared type and sent " +
                     "as a typed parameter, never as SQL, and a value the conversion would change is refused. A " +
                     "parameter left out takes its default (one without a default is an error), an OUTPUT one left " +
                     "out goes as NULL where its type can carry NULL, and a table-valued one cannot be given and " +
                     "compiles empty.")]
        string parameters = "",
        [Description("One SELECT to compile instead of a procedure, with literal values where a procedure would " +
                     "have parameters (a variable has no value here). CTEs, UNION, subqueries and query hints " +
                     "(OPTION) are accepted, and so are global temporary tables (##name); INTO, any other statement, " +
                     "local temporary tables (#name), linked servers and system functions that open files are " +
                     "refused. At most 32768 characters. " +
                     "Example: \"SELECT SecurityId, SUM(Price) FROM dbo.Quote WHERE ReferenceDate = '2026-11-27' GROUP BY SecurityId\"")]
        string query = "",
        [Description("Number of one statement to return alone, its statement_number. 0 (default) returns every " +
                     "statement, or the 20 costliest, with statement_index listing them all, when there are more.")]
        int statement = 0,
        [Description("How many of the costliest operators to keep per statement (default 40, at most 200). " +
                     "Every operator above them comes too, so that the tree reads from the root, and " +
                     "operators_shown can exceed this.")]
        int max_operators = 40)
        => ToolResponse.Guard(nameof(get_estimated_plan), () => GetReader(database).GetEstimatedPlan(
            Optional(procedure), Optional(schema), Optional(parameters), Optional(query), statement, max_operators));

    [McpServerTool(Title = "Compare two databases", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Compares the table and column structure of two configured databases, such as development and " +
        "production: tables present in only one, columns present in only one, and columns whose type " +
        "or nullability differ, each with its type_declaration so a difference reads as " +
        "'nvarchar(250) vs nvarchar(50)'. Use it to check a migration or detect drift. It compares " +
        "tables and columns only, not views, code, indexes or data; to see one differing table in " +
        "full, call get_table_schema on each database.")]
    public string compare_schemas(
        [Description("Source database name as registered in configuration.")]
        string source_database,
        [Description("Target database name as registered in configuration.")]
        string target_database,
        [Description("Source schema filter. Empty means every schema.")]
        string source_schema = "",
        [Description("Target schema filter. Empty means every schema.")]
        string target_schema = "")
        => ToolResponse.Guard(nameof(compare_schemas), () => SchemaReader.CompareSchemas(
            GetReader(source_database),
            GetReader(target_database),
            Optional(source_schema),
            Optional(target_schema)));

    [McpServerTool(Title = "Dependency diagram (DOT)", ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false)]
    [Description(
        "Generates a Graphviz DOT diagram of the dependencies between database objects: an arrow runs " +
        "from each table, view, procedure or function to the object it depends on, through a foreign " +
        "key or a reference in its code. Returns the DOT text in 'dot', ready for 'dot -Tsvg', and the " +
        "same graph as 'nodes' (with node_kind) and 'edges' (with dependency_kind). Use it to draw the " +
        "graph; for the edges alone use get_dependency_graph, and for what references a single table " +
        "use get_table_usage. A whole database makes an unreadable diagram, so narrow it with schema. " +
        "'visibility' says when references from code are missing for lack of permission.")]
    public string generate_dependency_dot(
        [Description("Name of the database as registered in the configuration.")]
        string database,
        [Description("Filter by schema name. Empty means every schema. Example: 'Feeder'")]
        string schema = "")
        => ToolResponse.Guard(nameof(generate_dependency_dot), () => GetReader(database).GenerateDependencyDot(Optional(schema)));
}
