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
}
