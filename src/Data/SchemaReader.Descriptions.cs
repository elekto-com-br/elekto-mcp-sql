// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

// What the database itself says about its objects: their extended properties, MS_Description above all.
public sealed partial class SchemaReader
{
    /// <summary>
    /// The extended property that holds a description. SQL Server reserves no name for it: this is the one the
    /// designers of Management Studio and Visual Studio write and most documentation tools read.
    /// </summary>
    private const string DescriptionProperty = "MS_Description";

    /// <summary>
    /// The most characters of a description that a listing or query_table returns: enough for a paragraph, and a
    /// limit on what a listing of hundreds of objects can cost. get_table_schema and the definitions return it whole.
    /// </summary>
    private const int ListedDescriptionLength = 500;

    /// <param name="Text">The description as written, or null when there is none or it is blank.</param>
    /// <param name="OtherProperties">The object's other extended properties, without Management Studio's own.</param>
    private sealed record ObjectDescription(string? Text, Dictionary<string, object?> OtherProperties);

    /// <summary>
    /// The description of a table, view, procedure or function, and its other extended properties.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Management Studio keeps properties of its own on objects, which say nothing about them: the layout of a view's
    /// diagram (MS_DiagramPaneCount and the numbered panes, thousands of characters each) and the mark of the objects
    /// behind database diagrams. They are left out.
    /// </para>
    /// <para>
    /// The value is read as the sql_variant it is. Converted to nvarchar, even to nvarchar(max), a varchar value past
    /// 4,000 characters is cut there without an error (measured on SQL Server 2025).
    /// </para>
    /// <para>
    /// A login that sees an object in the catalog sees its properties too (measured on SQL Server 2025 for GRANT and
    /// DENY on the object, its columns, its schema and the database), so null here does mean that there is none.
    /// </para>
    /// </remarks>
    private ObjectDescription ReadObjectDescription(SqlConnection conn, int objectId)
    {
        using var cmd = CreateCommand(conn, $"""
            SELECT ep.name, ep.value, CAST(CASE WHEN ep.name = N'{DescriptionProperty}' THEN 1 ELSE 0 END AS bit)
            FROM sys.extended_properties ep
            WHERE ep.class = 1
              AND ep.major_id = @objectId
              AND ep.minor_id = 0
              AND ep.name <> N'microsoft_database_tools_support'
              AND ep.name NOT LIKE N'MS[_]DiagramPane%'
            ORDER BY ep.name;
            """);
        cmd.Parameters.AddWithValue("@objectId", objectId);

        string? text = null;
        var others = new Dictionary<string, object?>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var value = reader.IsDBNull(1) ? null : reader.GetValue(1);
            if (!reader.GetBoolean(2)) others[reader.GetString(0)] = value;
            else if (value is string description) text = string.IsNullOrWhiteSpace(description) ? null : description;
            // A value that is not text is no description, but it is shown as the property it is.
            else if (value is not null) others[reader.GetString(0)] = value;
        }

        return new ObjectDescription(text, others);
    }

    /// <summary>
    /// The join that gives a listing its <c>ep.value AS description</c>, which must be its last column:
    /// <see cref="DescribedRows"/> takes it from there.
    /// </summary>
    /// <param name="securableClass">1 for an object, 3 for a schema.</param>
    /// <param name="idColumn">The column of the listing with its object_id, or its schema_id.</param>
    private static string DescriptionJoin(int securableClass, string idColumn) => $"""
        LEFT JOIN sys.extended_properties ep
               ON ep.class = {securableClass} AND ep.major_id = {idColumn} AND ep.minor_id = 0
              AND ep.name = N'{DescriptionProperty}'
        """;

    /// <summary>
    /// The rows of a listing, each with its description only when there is one, so that a database that describes
    /// nothing costs no more to list than before.
    /// </summary>
    private static List<Dictionary<string, object?>> DescribedRows(SqlCommand cmd)
    {
        var rows = QueryToRows(cmd);
        foreach (var row in rows)
        {
            row.Remove("description", out var value);
            AddDescription(row, value);
        }

        return rows;
    }

    /// <summary>
    /// Adds <c>description</c>, cut at <see cref="ListedDescriptionLength"/> with <c>description_truncated</c> beside
    /// it, when <paramref name="value"/> is text and not blank.
    /// </summary>
    private static void AddDescription(Dictionary<string, object?> target, object? value)
    {
        if (value is not string text || string.IsNullOrWhiteSpace(text)) return;

        if (text.Length <= ListedDescriptionLength)
        {
            target["description"] = text;
            return;
        }

        // Never between the two halves of a surrogate pair, which would leave half a character.
        var length = char.IsHighSurrogate(text[ListedDescriptionLength - 1]) ? ListedDescriptionLength - 1 : ListedDescriptionLength;
        target["description"] = text[..length];
        target["description_truncated"] = true;
    }

    /// <summary>
    /// Adds to query_table's answer the description of the table it read, when it has one. It is what a caller who
    /// goes straight to the data would otherwise miss.
    /// </summary>
    /// <remarks>
    /// <para>
    /// OBJECT_ID resolves the same text the query had in its FROM, so with no schema given it finds the object the
    /// query read, in the login's default schema. It is null for a table whose metadata is denied to a login that can
    /// still SELECT from it: such a table comes back with no description.
    /// </para>
    /// <para>
    /// The rows are already here, and a description is not worth losing them for, so whatever stops it from being read
    /// is reported in its place. The lock timeout is for a change to the table that begins between the two reads: one
    /// already open, even of a description alone, holds the table's own lock, and the query before this one waits for it.
    /// </para>
    /// </remarks>
    private void DescribeQueriedTable(SqlConnection conn, string quotedTable, Dictionary<string, object?> table)
    {
        try
        {
            using var cmd = CreateCommand(conn, WithLockTimeout($"""
                SELECT ep.value
                FROM sys.extended_properties ep
                WHERE ep.class = 1 AND ep.major_id = OBJECT_ID(@table) AND ep.minor_id = 0
                  AND ep.name = N'{DescriptionProperty}';
                """));
            cmd.Parameters.AddWithValue("@table", quotedTable);
            AddDescription(table, cmd.ExecuteScalar());
        }
        catch (SqlException ex)
        {
            table["description_unavailable"] =
                $"The description, if there is one, could not be read (error {ex.Number}): {ex.Message}";
        }
    }
}
