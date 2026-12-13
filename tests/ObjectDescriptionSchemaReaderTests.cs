// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// Which object a name stands for, and what the database says about it. The same names live in two schemas,
/// north and south, with different columns, keys and descriptions, so that anything read from the wrong one
/// shows.
/// </summary>
[TestFixture]
public class ObjectDescriptionSchemaReaderTests
{
    private const string PriceDescription =
        "Catálogo diário de produtos.\r\nNão é fonte de preço: ListPrice é o da véspera.";

    /// <summary>7,500 bytes, the most an extended property holds, and past the 4,000 characters nvarchar(n) stops at.</summary>
    private static readonly string LongDescription = new string('d', 7_499) + "!";

    private static TestDatabase _db = null!;

    private static SchemaReader Reader => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, "CREATE SCHEMA north;");
        Execute(conn, "CREATE SCHEMA south;");

        Execute(conn, """
            CREATE TABLE north.Price (
                ProductCode VARCHAR(20) NOT NULL,
                ListPrice   MONEY       NOT NULL,
                CONSTRAINT PK_Price PRIMARY KEY (ProductCode),
                CONSTRAINT CK_North_Price CHECK (ListPrice > 0)
            );
            """);
        Execute(conn, """
            CREATE TABLE south.Price (
                PriceId     INT         NOT NULL,
                ProductCode VARCHAR(20) NOT NULL,
                Quoted      DATE        NOT NULL,
                CONSTRAINT PK_Price PRIMARY KEY (PriceId),
                CONSTRAINT UQ_South_Price UNIQUE (ProductCode, Quoted)
            );
            """);
        Execute(conn, "CREATE VIEW north.Current_Price AS SELECT ProductCode FROM north.Price;");
        Execute(conn, "CREATE VIEW south.Current_Price AS SELECT PriceId, Quoted FROM south.Price;");
        // One name, a table in one schema and a view in the other.
        Execute(conn, "CREATE TABLE north.Stock (StockId INT NOT NULL);");
        Execute(conn, "CREATE VIEW south.Stock AS SELECT PriceId FROM south.Price;");
        Execute(conn, "CREATE PROCEDURE north.Reprice AS SELECT 1 AS North;");
        Execute(conn, "CREATE PROCEDURE south.Reprice AS SELECT 1 AS South;");
        Execute(conn, "CREATE FUNCTION north.Discount (@rate INT) RETURNS INT AS BEGIN RETURN @rate END;");
        Execute(conn, "CREATE TABLE north.Wordy (WordyId INT NOT NULL);");
        Execute(conn, "CREATE TABLE north.Blank (BlankId INT NOT NULL);");
        Execute(conn, "CREATE TABLE north.Numbered (NumberedId INT NOT NULL);");

        Describe(conn, "MS_Description", PriceDescription, "north", "TABLE", "Price");
        Describe(conn, "MS_Description", "A code of the catalogue", "north", "TABLE", "Price", "ProductCode");
        Describe(conn, "AGENTS.md", "Read the last row up to the date.", "north", "TABLE", "Price");
        // south.Price, the other table of the name, has a property but no description.
        Describe(conn, "Owner", "Sales", "south", "TABLE", "Price");

        Describe(conn, "MS_Description", "The prices in force", "north", "VIEW", "Current_Price");
        Describe(conn, "MS_DiagramPane1", "[0E232FF0-B466] Begin DesignProperties", "north", "VIEW", "Current_Price");
        Describe(conn, "MS_DiagramPane2", "End", "north", "VIEW", "Current_Price");
        Describe(conn, "MS_DiagramPaneCount", 2, "north", "VIEW", "Current_Price");
        Describe(conn, "microsoft_database_tools_support", 1, "north", "VIEW", "Current_Price");

        Describe(conn, "MS_Description", "Recomputes every price", "north", "PROCEDURE", "Reprice");
        Describe(conn, "MS_Description", "The discount for a rate", "north", "FUNCTION", "Discount");
        // varchar, as an nvarchar value stops at 3,750 characters.
        Describe(conn, "MS_Description", new SqlParameter("@value", SqlDbType.VarChar, 8_000) { Value = LongDescription },
            "north", "TABLE", "Wordy");
        Describe(conn, "MS_Description", "  \r\n ", "north", "TABLE", "Blank");
        Describe(conn, "MS_Description", 42, "north", "TABLE", "Numbered");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Adds an extended property to an object of a schema, or to a column of it.</summary>
    private static void Describe(
        SqlConnection conn, string name, object value, string schema, string type, string objectName, string? column = null)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            EXEC sp_addextendedproperty @name = @name, @value = @value,
                @level0type = 'SCHEMA', @level0name = '{schema}', @level1type = '{type}', @level1name = '{objectName}'
                {(column is null ? "" : $", @level2type = 'COLUMN', @level2name = '{column}'")};
            """;
        cmd.Parameters.AddWithValue("@name", name);
        cmd.Parameters.Add(value as SqlParameter ?? new SqlParameter("@value", value));
        cmd.ExecuteNonQuery();
    }

    private static string[] Names(JsonElement list, string property) =>
        list.EnumerateArray().Select(e => e.GetProperty(property).GetString()!).ToArray();

    private static string Serialized(object? example) => JsonSerializer.Serialize(example);

    #region Which object a name stands for

    [Test]
    public void GetTableSchema_NameInTwoSchemas_IsRefused_NamingBothAndWhatTheyAre()
    {
        var ex = Assert.Throws<ToolInputException>(() => Reader.GetTableSchema("Stock", schema: null))!;

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("north (table)").And.Contain("south (view)"));
            Assert.That(ex.Hint, Does.Contain("'schema'"));
            Assert.That(Serialized(ex.Example), Is.EqualTo("""{"table":"Stock","schema":"north"}"""));
        });
    }

    [Test]
    public void GetTableSchema_NameInTwoSchemas_WithTheSchema_IsThatTableAlone()
    {
        var south = Parse(Reader.GetTableSchema("Price", "south"));

        Assert.Multiple(() =>
        {
            Assert.That(Names(south.GetProperty("columns"), "column_name"), Is.EqualTo(new[] { "PriceId", "ProductCode", "Quoted" }));
            Assert.That(Names(south.GetProperty("primary_keys"), "column_name"), Is.EqualTo(new[] { "PriceId" }));
            Assert.That(Names(south.GetProperty("indexes"), "key_columns"), Is.EquivalentTo(new[] { "PriceId", "ProductCode, Quoted" }));
            Assert.That(south.GetProperty("checks").GetArrayLength(), Is.Zero);
            Assert.That(Names(south.GetProperty("unique_constraints"), "unique_constraint_name"), Is.EqualTo(new[] { "UQ_South_Price" }));
        });
    }

    [Test]
    public void GetTableSchema_NameInOneSchemaAlone_NeedsNoSchema()
    {
        var result = Parse(Reader.GetTableSchema("Posicao", schema: null));

        Assert.That(Names(result.GetProperty("foreign_keys"), "fk_name"), Is.EqualTo(new[] { "FK_Posicao_Instrumento" }));
    }

    [Test]
    public void GetTableSchema_MissingTable_IsRefused_NotEmpty()
    {
        var ex = Assert.Throws<ToolInputException>(() => Reader.GetTableSchema("NoSuchTable", "north"))!;

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("No table or view named 'NoSuchTable' in schema 'north' is visible"));
            Assert.That(ex.Hint, Does.Contain("list_tables"));
        });
    }

    [Test]
    public void GetTableSchema_TableTheLoginCannotSee_IsNotSaidToBeMissing()
    {
        var narrow = _db.ReaderAs(TestDatabase.NarrowLogin);

        var ex = Assert.Throws<ToolInputException>(() => narrow.GetTableSchema("Price", "south"))!;

        Assert.That(ex.Hint, Does.Contain("Either it does not exist, or the login holds no permission on it")
            .And.Contain("check_permissions"));
    }

    [TestCase("sys", "objects")]
    [TestCase("INFORMATION_SCHEMA", "COLUMNS")]
    public void GetTableSchema_SystemView_IsNotSaidToBeMissing(string schema, string view)
    {
        var ex = Assert.Throws<ToolInputException>(() => Reader.GetTableSchema(view, schema))!;

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("system views").And.Not.Contain("No table"));
            Assert.That(ex.Hint, Does.Contain("query_table"));
        });
    }

    [Test]
    public void GetViewDefinition_NameInTwoSchemas_IsRefused()
    {
        var ex = Assert.Throws<ToolInputException>(() => Reader.GetViewDefinition("Current_Price", schema: null))!;

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("north (view)").And.Contain("south (view)"));
            Assert.That(Serialized(ex.Example), Is.EqualTo("""{"view":"Current_Price","schema":"north"}"""));
        });
    }

    [Test]
    public void GetViewDefinition_NameInTwoSchemas_WithTheSchema_HasThatViewsColumns()
    {
        var result = Parse(Reader.GetViewDefinition("Current_Price", "south"));

        Assert.Multiple(() =>
        {
            Assert.That(Names(result.GetProperty("columns"), "column_name"), Is.EqualTo(new[] { "PriceId", "Quoted" }));
            Assert.That(result.GetProperty("definition").GetArrayLength(), Is.EqualTo(1));
        });
    }

    [Test]
    public void GetProcedureDefinition_NameInTwoSchemas_ReturnsEachWithItsSchema()
    {
        var rows = Parse(Reader.GetProcedureDefinition("Reprice", schema: null));

        Assert.Multiple(() =>
        {
            Assert.That(Names(rows, "schema_name"), Is.EqualTo(new[] { "north", "south" }));
            Assert.That(rows[0].TryGetProperty("object_id", out _), Is.False);
        });
    }

    #endregion

    #region Structure and definitions

    [Test]
    public void GetTableSchema_Description_ComesWholeAndBeforeTheColumns()
    {
        var json = Reader.GetTableSchema("Price", "north");
        var table = Parse(json).GetProperty("table");

        Assert.Multiple(() =>
        {
            Assert.That(json, Does.StartWith("{\"table\":"));
            Assert.That(table.GetProperty("schema").GetString(), Is.EqualTo("north"));
            Assert.That(table.GetProperty("name").GetString(), Is.EqualTo("Price"));
            Assert.That(table.GetProperty("type").GetString(), Is.EqualTo("table"));
            Assert.That(table.GetProperty("description").GetString(), Is.EqualTo(PriceDescription));
        });
    }

    [Test]
    public void GetTableSchema_OtherProperties_LeaveTheDescriptionOut()
    {
        var properties = Parse(Reader.GetTableSchema("Price", "north")).GetProperty("table").GetProperty("extended_properties");

        Assert.That(properties.EnumerateObject().Select(p => (p.Name, p.Value.GetString())),
            Is.EqualTo(new[] { ("AGENTS.md", "Read the last row up to the date.") }));
    }

    [Test]
    public void GetTableSchema_ColumnProperties_StayAsTheyWere()
    {
        var column = Parse(Reader.GetTableSchema("Price", "north")).GetProperty("columns")[0];

        Assert.Multiple(() =>
        {
            Assert.That(column.GetProperty("description").GetString(), Is.EqualTo("A code of the catalogue"));
            Assert.That(column.GetProperty("extended_properties").GetProperty("MS_Description").GetString(),
                Is.EqualTo("A code of the catalogue"));
        });
    }

    [Test]
    public void GetTableSchema_WithoutADescription_SaysNull_NotTheOtherTablesOfTheName()
    {
        var table = Parse(Reader.GetTableSchema("Price", "south")).GetProperty("table");

        Assert.Multiple(() =>
        {
            Assert.That(table.GetProperty("description").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(table.GetProperty("extended_properties").GetProperty("Owner").GetString(), Is.EqualTo("Sales"));
        });
    }

    [Test]
    public void GetTableSchema_LongDescription_IsNotCut()
    {
        var table = Parse(Reader.GetTableSchema("Wordy", "north")).GetProperty("table");

        Assert.That(table.GetProperty("description").GetString(), Is.EqualTo(LongDescription));
    }

    [Test]
    public void GetTableSchema_BlankDescription_CountsAsNone()
    {
        var table = Parse(Reader.GetTableSchema("Blank", "north")).GetProperty("table");

        Assert.Multiple(() =>
        {
            Assert.That(table.GetProperty("description").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(table.GetProperty("extended_properties").EnumerateObject(), Is.Empty);
        });
    }

    [Test]
    public void GetTableSchema_DescriptionThatIsNotText_IsShownAsAProperty()
    {
        var table = Parse(Reader.GetTableSchema("Numbered", "north")).GetProperty("table");

        Assert.Multiple(() =>
        {
            Assert.That(table.GetProperty("description").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(table.GetProperty("extended_properties").GetProperty("MS_Description").GetInt32(), Is.EqualTo(42));
        });
    }

    [Test]
    public void GetViewDefinition_HasTheDescription_WithoutTheDiagramOfManagementStudio()
    {
        var definition = Parse(Reader.GetViewDefinition("Current_Price", "north")).GetProperty("definition")[0];

        Assert.Multiple(() =>
        {
            Assert.That(definition.GetProperty("description").GetString(), Is.EqualTo("The prices in force"));
            Assert.That(definition.GetProperty("extended_properties").EnumerateObject(), Is.Empty);
            Assert.That(definition.EnumerateObject().Select(p => p.Name).ToList().IndexOf("description"),
                Is.LessThan(definition.EnumerateObject().Select(p => p.Name).ToList().IndexOf("definition")));
        });
    }

    [Test]
    public void GetProcedureDefinition_EachOfTheName_HasItsOwnDescription()
    {
        var rows = Parse(Reader.GetProcedureDefinition("Reprice", schema: null));

        Assert.Multiple(() =>
        {
            Assert.That(rows[0].GetProperty("description").GetString(), Is.EqualTo("Recomputes every price"));
            Assert.That(rows[1].GetProperty("description").ValueKind, Is.EqualTo(JsonValueKind.Null));
        });
    }

    [Test]
    public void GetFunctionDefinition_HasTheDescription()
    {
        var row = Parse(Reader.GetFunctionDefinition("Discount", "north"))[0];

        Assert.That(row.GetProperty("description").GetString(), Is.EqualTo("The discount for a rate"));
    }

    [Test]
    public void ReaderThatCannotSeeDefinitions_StillGetsTheDescription()
    {
        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);

        Assert.Multiple(() =>
        {
            Assert.That(Parse(reader.GetTableSchema("Price", "north")).GetProperty("table").GetProperty("description").GetString(),
                Is.EqualTo(PriceDescription));
            var view = Parse(reader.GetViewDefinition("Current_Price", "north")).GetProperty("definition")[0];
            Assert.That(view.GetProperty("definition_visible").GetBoolean(), Is.False);
            Assert.That(view.GetProperty("description").GetString(), Is.EqualTo("The prices in force"));
        });
    }

    #endregion
}
