// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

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
}
