// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// The same reader, run as logins that cannot see everything. SQL Server filters the catalog for
/// them without an error, so what is tested here is that the server says so instead of answering
/// as though it saw the whole database.
/// </summary>
[TestFixture]
public class RestrictedLoginSchemaReaderTests
{
    private static TestDatabase _db = null!;

    [OneTimeSetUp]
    public static async Task CreateDatabase() => _db = await TestDatabase.CreateAsync();

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static SchemaReader Owner => new(_db.ConnectionString);
    private static SchemaReader Reader => _db.ReaderAs(TestDatabase.ReaderLogin);
    private static SchemaReader Viewer => _db.ReaderAs(TestDatabase.ViewerLogin);
    private static SchemaReader Inserter => _db.ReaderAs(TestDatabase.InsertLogin);
    private static SchemaReader Narrow => _db.ReaderAs(TestDatabase.NarrowLogin);

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Area(JsonElement report, string area) =>
        report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == area);

    #region The owner sees everything

    [Test]
    public void Owner_Overview_ReportsCompleteVisibility()
    {
        var overview = Parse(Owner.GetDatabaseOverview());

        var visibility = overview.GetProperty("visibility");
        Assert.That(visibility.GetProperty("complete").GetBoolean(), Is.True);
        Assert.That(visibility.TryGetProperty("notes", out _), Is.False);
    }

    [Test]
    public void Owner_CheckPermissions_EveryAreaIsComplete_AndNothingToGrant()
    {
        var report = Parse(Owner.CheckPermissions());

        Assert.That(report.GetProperty("tools").EnumerateArray().Select(t => t.GetProperty("status").GetString()),
            Is.All.EqualTo("complete"));
        Assert.That(report.GetProperty("grant_script").ValueKind, Is.EqualTo(JsonValueKind.Null));
    }

    [Test]
    public void Owner_CheckPermissions_IsNotReadOnly()
    {
        var writeAccess = Parse(Owner.CheckPermissions()).GetProperty("write_access");

        Assert.That(writeAccess.GetProperty("read_only").GetBoolean(), Is.False);
        Assert.That(writeAccess.GetProperty("roles").EnumerateArray().Select(r => r.GetString()),
            Has.Member("db_owner"));
    }

    #endregion

    #region db_datareader alone

    [Test]
    public void Reader_Overview_CountsOnlyWhatItSees_AndSaysSo()
    {
        var overview = Parse(Reader.GetDatabaseOverview());

        // The seed has two procedures; this login holds no permission on either, so SQL Server
        // reports none — which is exactly the answer that must not pass for the truth.
        Assert.That(overview.GetProperty("procedure_count").GetInt32(), Is.Zero);
        var visibility = overview.GetProperty("visibility");
        Assert.That(visibility.GetProperty("complete").GetBoolean(), Is.False);
        Assert.That(visibility.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
            Has.Some.Contains("VIEW DEFINITION"));
        Assert.That(visibility.GetProperty("hint").GetString(), Does.Contain("check_permissions"));
    }

    [Test]
    public void Reader_Overview_StillSeesEveryTable()
    {
        var overview = Parse(Reader.GetDatabaseOverview());

        Assert.That(overview.GetProperty("table_count").GetInt32(), Is.EqualTo(3));
    }

    [Test]
    public void Reader_ListProcedures_DoesNotFail()
    {
        var rows = Parse(Reader.ListProcedures(schema: null));

        Assert.That(rows.ValueKind, Is.EqualTo(JsonValueKind.Array));
        Assert.That(rows.GetArrayLength(), Is.Zero);
    }

    [Test]
    public void Reader_ListFunctions_HiddenDefinitionsHaveNoMetrics()
    {
        // SELECT on the database reaches the two table-valued functions, but not the scalar one,
        // and none of their text.
        var rows = Parse(Reader.ListFunctions(schema: null)).EnumerateArray().ToList();

        Assert.That(rows.Select(r => r.GetProperty("function_name").GetString()),
            Is.EquivalentTo(new[] { "fn_InstrumentosVencendoEm", "fn_PosicoesAcimaDe" }));
        foreach (var row in rows)
        {
            Assert.That(row.GetProperty("definition_visible").GetBoolean(), Is.False);
            Assert.That(row.GetProperty("line_count").ValueKind, Is.EqualTo(JsonValueKind.Null),
                "A hidden definition must not read as a body of zero lines.");
        }
    }

    [Test]
    public void Reader_GetProcedureDefinition_OfAnInvisibleProcedure_SaysItMayBeHidden()
    {
        var ex = Assert.Throws<ToolInputException>(() => Reader.GetProcedureDefinition("sp_ObterInstrumento", schema: null));

        Assert.That(ex!.Message, Does.Contain("visible to this login"));
        Assert.That(ex.Hint, Does.Contain("VIEW DEFINITION"));
    }

    [Test]
    public void Reader_GetViewDefinition_SeesTheViewButNotItsText()
    {
        var result = Parse(Reader.GetViewDefinition("vw_InstrumentosAtivos", schema: "dbo"));

        var definition = result.GetProperty("definition")[0];
        Assert.That(definition.GetProperty("definition_visible").GetBoolean(), Is.False);
        Assert.That(definition.GetProperty("definition").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(definition.GetProperty("definition_hint").GetString(), Does.Contain("VIEW DEFINITION"));
        Assert.That(result.GetProperty("columns").GetArrayLength(), Is.GreaterThan(0));
    }

    [Test]
    public void Reader_GetIndexHealth_KeepsTheDuplicates_AndMarksTheDmvSectionsUnavailable()
    {
        var result = Parse(Reader.GetIndexHealth(schema: "financeiro"));

        Assert.That(result.GetProperty("duplicate_indexes").GetArrayLength(), Is.GreaterThan(0));
        Assert.That(result.GetProperty("unused_indexes").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(result.GetProperty("missing_index_suggestions").ValueKind, Is.EqualTo(JsonValueKind.Null));

        var visibility = result.GetProperty("visibility");
        Assert.That(visibility.GetProperty("complete").GetBoolean(), Is.False);
        Assert.That(visibility.GetProperty("unavailable").EnumerateArray()
                .Select(u => u.GetProperty("section").GetString()),
            Is.EquivalentTo(new[] { "unused_indexes", "missing_index_suggestions" }));
        // What SQL Server refused is a permission, which check_permissions reports and grants.
        Assert.That(visibility.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
            Has.Some.Contains("VIEW SERVER STATE"));
        Assert.That(visibility.TryGetProperty("hint", out _), Is.True);
    }

    [Test]
    public void Reader_GetTableUsage_StillReportsForeignKeys_AndSaysModulesMayBeMissing()
    {
        var result = Parse(Reader.GetTableUsage("Instrumento", schema: "dbo"));

        Assert.That(result.GetProperty("foreign_key_usage").GetArrayLength(), Is.GreaterThan(0));
        Assert.That(result.GetProperty("visibility").GetProperty("complete").GetBoolean(), Is.False);
    }

    [Test]
    public void Reader_GenerateDependencyDot_StillDrawsForeignKeys_AndSaysModulesMayBeMissing()
    {
        var result = Parse(Reader.GenerateDependencyDot(schema: null));

        Assert.That(result.GetProperty("edges").EnumerateArray()
                .Select(e => e.GetProperty("dependency_kind").GetString()),
            Has.Member("FOREIGN_KEY"));
        Assert.That(result.GetProperty("visibility").GetProperty("complete").GetBoolean(), Is.False);
    }

    [Test]
    public void Reader_CheckPermissions_NamesWhatIsMissing_WithTheGrant()
    {
        var report = Parse(Reader.CheckPermissions());

        var modules = Area(report, "module_definitions");
        Assert.That(modules.GetProperty("status").GetString(), Is.EqualTo("partial"));
        Assert.That(modules.GetProperty("grant").GetString(),
            Is.EqualTo($"GRANT VIEW DEFINITION TO [{TestDatabase.ReaderLogin}];"));

        Assert.That(Area(report, "tables_and_views").GetProperty("status").GetString(), Is.EqualTo("complete"));
        Assert.That(Area(report, "index_usage").GetProperty("status").GetString(), Is.EqualTo("partial"));
        // db_datareader carries SELECT on the database, which reaches sys.sql_expression_dependencies;
        // what is missing is the VIEW DEFINITION that decides which references it returns.
        Assert.That(Area(report, "sql_dependencies").GetProperty("status").GetString(), Is.EqualTo("partial"));

        Assert.That(report.GetProperty("grant_script").GetString(),
            Does.Contain($"USE [{TestDatabase.DatabaseName}];")
                .And.Contain($"GRANT VIEW DEFINITION TO [{TestDatabase.ReaderLogin}];")
                .And.Contain("USE master;"));
    }

    [Test]
    public void Reader_CheckPermissions_GrantsTheServerPermissionOfItsVersion()
    {
        var report = Parse(Reader.CheckPermissions());
        var major = report.GetProperty("identity").GetProperty("server_version").GetProperty("major").GetInt32();

        Assert.That(Area(report, "index_usage").GetProperty("grant").GetString(),
            Is.EqualTo($"USE master; GRANT {SchemaReader.ServerStatePermission(major)} TO [{TestDatabase.ReaderLogin}];"));
    }

    [Test]
    public void Reader_CheckPermissions_ListsSchemaLevelViewDefinition()
    {
        var schemas = Parse(Reader.CheckPermissions()).GetProperty("schema_view_definition");

        Assert.That(schemas.GetProperty("missing").EnumerateArray().Select(s => s.GetString()),
            Is.SupersetOf(new[] { "dbo", "financeiro" }));
    }

    [Test]
    public void Reader_CheckPermissions_IsReadOnly()
    {
        var writeAccess = Parse(Reader.CheckPermissions()).GetProperty("write_access");

        Assert.That(writeAccess.GetProperty("read_only").GetBoolean(), Is.True);
    }

    #endregion

    #region db_datareader with the recommended database permissions

    [Test]
    public void Viewer_Overview_SeesEveryProcedure()
    {
        var overview = Parse(Viewer.GetDatabaseOverview());

        Assert.That(overview.GetProperty("procedure_count").GetInt32(), Is.EqualTo(2));
        Assert.That(overview.GetProperty("visibility").GetProperty("complete").GetBoolean(), Is.True);
    }

    [Test]
    public void Viewer_ListProcedures_ReportsReferencesAndMetrics()
    {
        var row = Parse(Viewer.ListProcedures(schema: "financeiro"))[0];

        Assert.That(row.GetProperty("definition_visible").GetBoolean(), Is.True);
        Assert.That(row.GetProperty("line_count").GetInt32(), Is.GreaterThan(0));
        Assert.That(row.GetProperty("referenced_object_count").GetInt32(), Is.GreaterThan(0));
    }

    [Test]
    public void Viewer_GetTableUsage_FindsTheModulesThatUseTheTable()
    {
        var result = Parse(Viewer.GetTableUsage("Instrumento", schema: "dbo"));

        Assert.That(result.GetProperty("sql_module_usage").EnumerateArray()
                .Select(r => r.GetProperty("referencing_object").GetString()),
            Has.Member("vw_InstrumentosAtivos"));
        Assert.That(result.GetProperty("visibility").GetProperty("complete").GetBoolean(), Is.True);
    }

    [Test]
    public void Viewer_CheckPermissions_OnlyShowplanAndTheServerPermissionAreMissing()
    {
        var report = Parse(Viewer.CheckPermissions());

        Assert.That(Area(report, "module_definitions").GetProperty("status").GetString(), Is.EqualTo("complete"));
        Assert.That(Area(report, "sql_dependencies").GetProperty("status").GetString(), Is.EqualTo("complete"));
        Assert.That(Area(report, "index_usage").GetProperty("status").GetString(), Is.EqualTo("partial"));
        Assert.That(Area(report, "estimated_plan").GetProperty("status").GetString(), Is.EqualTo("unavailable"));
        Assert.That(report.GetProperty("grant_script").GetString(), Does.StartWith(
            $"USE [{TestDatabase.DatabaseName}];\nGRANT SHOWPLAN TO [{TestDatabase.ViewerLogin}];\nUSE master;\n"));
        Assert.That(report.TryGetProperty("schema_view_definition", out _), Is.False);
    }

    #endregion

    #region Outside db_datareader, with a couple of object grants

    [Test]
    public void Narrow_ListProcedures_DoesNotFail_WhenDependenciesCannotBeRead()
    {
        var rows = Parse(Narrow.ListProcedures(schema: null)).EnumerateArray().ToList();

        var row = rows.Single();
        Assert.That(row.GetProperty("procedure_name").GetString(), Is.EqualTo("sp_ObterInstrumento"));
        Assert.That(row.GetProperty("definition_visible").GetBoolean(), Is.False);
        Assert.That(row.GetProperty("referenced_object_count").ValueKind, Is.EqualTo(JsonValueKind.Null));
    }

    [Test]
    public void Narrow_GetDependencyGraph_FailsSayingWhatIsMissing()
    {
        var ex = Assert.Throws<ToolInputException>(() => Narrow.GetDependencyGraph(schema: null));

        Assert.That(ex!.Message, Does.Contain("sys.sql_expression_dependencies"));
        Assert.That(ex.Hint, Does.Contain("check_permissions"));
    }

    [Test]
    public void Narrow_GetTableUsage_ModuleUsageIsUnknown_NotEmpty()
    {
        var result = Parse(Narrow.GetTableUsage("Instrumento", schema: "dbo"));

        Assert.That(result.GetProperty("sql_module_usage").ValueKind, Is.EqualTo(JsonValueKind.Null));
        Assert.That(result.GetProperty("visibility").GetProperty("notes")[0].GetString(),
            Does.Contain("sys.sql_expression_dependencies"));
    }

    [Test]
    public void Narrow_Overview_SaysTablesMayBeMissingToo()
    {
        var overview = Parse(Narrow.GetDatabaseOverview());

        Assert.That(overview.GetProperty("table_count").GetInt32(), Is.EqualTo(1));
        Assert.That(overview.GetProperty("visibility").GetProperty("notes").EnumerateArray()
                .Select(n => n.GetString()),
            Has.Some.Contains("tables and views it holds no permission on"));
    }

    [Test]
    public void Narrow_CheckPermissions_AsksForEveryDatabasePermission()
    {
        var report = Parse(Narrow.CheckPermissions());

        Assert.That(Area(report, "tables_and_views").GetProperty("status").GetString(), Is.EqualTo("partial"));
        Assert.That(Area(report, "sql_dependencies").GetProperty("status").GetString(), Is.EqualTo("unavailable"));
        Assert.That(Area(report, "sql_dependencies").GetProperty("grant").GetString(),
            Does.Contain($"GRANT SELECT ON sys.sql_expression_dependencies TO [{TestDatabase.NarrowLogin}];"));
        // The script joins the areas, and db_datareader already covers the dependency view.
        Assert.That(report.GetProperty("grant_script").GetString(),
            Does.Contain($"ALTER ROLE db_datareader ADD MEMBER [{TestDatabase.NarrowLogin}];")
                .And.Not.Contain("sys.sql_expression_dependencies"));
    }

    [Test]
    public void Narrow_CheckPermissions_ExecuteAloneDoesNotMakeItWritable()
    {
        var writeAccess = Parse(Narrow.CheckPermissions()).GetProperty("write_access");

        Assert.That(writeAccess.GetProperty("read_only").GetBoolean(), Is.True);
        Assert.That(writeAccess.GetProperty("schema_and_object_grants").EnumerateArray()
                .Select(g => g.GetProperty("permission").GetString()),
            Has.Member("EXECUTE"));
    }

    #endregion

    #region A "read-only" login with one object-level GRANT

    [Test]
    public void Inserter_CheckPermissions_IsNotReadOnly_BecauseOfAnObjectGrant()
    {
        var writeAccess = Parse(Inserter.CheckPermissions()).GetProperty("write_access");

        Assert.That(writeAccess.GetProperty("read_only").GetBoolean(), Is.False);
        Assert.That(writeAccess.GetProperty("roles").GetArrayLength(), Is.Zero,
            "No role gives it away; only the object-level GRANT does.");
        var insert = writeAccess.GetProperty("schema_and_object_grants").EnumerateArray()
            .Single(g => g.GetProperty("permission").GetString() == "INSERT");
        Assert.That(insert.GetProperty("scope").GetString(), Is.EqualTo("object"));
        Assert.That(insert.GetProperty("count").GetInt32(), Is.EqualTo(1));
    }

    #endregion

    #region Logins that can write still write nothing through query_table

    /// <summary>
    /// Up to 2.3.5, 'where' and 'order_by' could each end the clause they went into and stack a second
    /// statement, which SQL Server ran with whatever the login was allowed to do. The inserter may
    /// INSERT into dbo.Instrumento and the owner may do anything, so here nothing but query_table
    /// itself stands in the way.
    /// </summary>
    private static IEnumerable<TestCaseData> StackedWrites() =>
    [
        new TestCaseData("where", "1=1) INSERT INTO dbo.Instrumento (Codigo, Descricao) VALUES ('STACKED', N'Stacked') --")
            .SetArgDisplayNames("where", "INSERT after a closed parenthesis"),
        new TestCaseData("where", "1=1) DELETE FROM dbo.Instrumento WHERE Codigo = 'WEGE3' --")
            .SetArgDisplayNames("where", "DELETE after a closed parenthesis"),
        new TestCaseData("order_by", "InstrumentoId; INSERT INTO dbo.Instrumento (Codigo, Descricao) VALUES ('STACKED', N'Stacked')")
            .SetArgDisplayNames("order_by", "INSERT after a semicolon"),
        new TestCaseData("order_by", "InstrumentoId DELETE FROM dbo.Instrumento WHERE Codigo = 'WEGE3' --")
            .SetArgDisplayNames("order_by", "DELETE with no separator"),
    ];

    [TestCaseSource(nameof(StackedWrites))]
    public void Inserter_QueryTable_WritesNothingThroughAStackedStatement(string parameter, string value) =>
        AssertWritesNothing(Inserter, parameter, value);

    [TestCaseSource(nameof(StackedWrites))]
    public void Owner_QueryTable_WritesNothingThroughAStackedStatement(string parameter, string value) =>
        AssertWritesNothing(Owner, parameter, value);

    private static void AssertWritesNothing(SchemaReader reader, string parameter, string value)
    {
        var before = InstrumentoCodes();

        var ex = Assert.Throws<ToolInputException>(() => reader.QueryTable(
            "Instrumento", schema: "dbo", columns: null,
            where: parameter == "where" ? value : null,
            orderBy: parameter == "order_by" ? value : null,
            top: 10, skip: 0, maxRows: 100));

        Assert.Multiple(() =>
        {
            // Refused by query_table before anything was sent, not rejected by SQL Server afterwards.
            Assert.That(ex!.Message, Does.StartWith($"'{parameter}'"));
            Assert.That(InstrumentoCodes(), Is.EqualTo(before), "dbo.Instrumento must not change.");
        });
    }

    /// <summary>Every code in dbo.Instrumento, read as the owner and without going through the reader.</summary>
    private static List<string> InstrumentoCodes()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT Codigo FROM dbo.Instrumento ORDER BY Codigo;";
        using var reader = cmd.ExecuteReader();
        var codes = new List<string>();
        while (reader.Read()) codes.Add(reader.GetString(0));
        return codes;
    }

    #endregion

    #region Names SQL Server reads as a refused function

    /// <summary>
    /// Spellings the parser takes for other names, which SQL Server reads as sys.dm_os_file_exists in a
    /// database with SQL_Latin1_General_CP1_CI_AS. Each is called on a local path, so that a command
    /// that got through would only answer with rows, and the test would see them.
    /// </summary>
    private static IEnumerable<TestCaseData> LookAlikes() =>
    [
        new TestCaseData("dm_os_file_exists ").SetArgDisplayNames("spaces after the name"),
        new TestCaseData("\uff44\uff4d_os_file_exists").SetArgDisplayNames("full-width letters"),
        new TestCaseData("dm\uff3fos_file_exists").SetArgDisplayNames("a full-width low line"),
        new TestCaseData("dm_os_file_\u200dexists").SetArgDisplayNames("a zero-width joiner"),
        new TestCaseData("dm_os_\ufefffile_exists").SetArgDisplayNames("U+FEFF"),
        new TestCaseData("dm_os_file_exists\U0001F600").SetArgDisplayNames("an emoji after the name"),
        new TestCaseData("dm_os_\ufb01le_exists").SetArgDisplayNames("the ligature fi"),
    ];

    [TestCaseSource(nameof(LookAlikes))]
    public void Owner_QueryTable_RefusesANameSqlServerReadsAsAFileFunction(string name) =>
        AssertReadAsFileFunction(Owner, name);

    /// <remarks>
    /// The least the narrow login can do is read one table. The check reads sys.all_objects, whose rows
    /// for system functions every login sees; if it saw none, the command would run and answer.
    /// </remarks>
    [TestCaseSource(nameof(LookAlikes))]
    public void Narrow_QueryTable_RefusesANameSqlServerReadsAsAFileFunction(string name) =>
        AssertReadAsFileFunction(Narrow, name);

    [Test]
    public void Owner_QueryTable_RefusesANameSqlServerReadsAsAFileFunction_InOrderBy()
    {
        var ex = Assert.Throws<ToolInputException>(() => Owner.QueryTable(
            "Instrumento", schema: "dbo", columns: null, where: null,
            orderBy: "(SELECT TOP 1 file_exists FROM sys.[dm_os_file_exists ](N'C:/x'))",
            top: 10, skip: 0, maxRows: 100));

        Assert.That(ex!.Message, Does.StartWith("'order_by' names dm_os_file_exists<U+0020>, which SQL Server reads as "
                                                + "sys.dm_os_file_exists"));
    }

    /// <summary>A name in three parts is read under its own database's collation, so that catalog is asked too.</summary>
    [Test]
    public void Owner_QueryTable_RefusesANameSqlServerReadsAsAFileFunction_InAThreePartName()
    {
        var ex = Assert.Throws<ToolInputException>(() => Owner.QueryTable(
            "Instrumento", schema: "dbo", columns: null,
            where: $"EXISTS (SELECT 1 FROM [{TestDatabase.DatabaseName}].sys.[dm_os_file_exists ](N'C:/x'))",
            orderBy: null, top: 10, skip: 0, maxRows: 100));

        Assert.That(ex!.Message, Does.StartWith("'where' names dm_os_file_exists<U+0020>"));
    }

    /// <summary>The check on names needs nothing more than reading a table does.</summary>
    [Test]
    public void Narrow_QueryTable_WithAWhereAndAnOrderBy_StillReads()
    {
        var result = Parse(Narrow.QueryTable(
            "Instrumento", schema: "dbo", columns: "Codigo", where: "Codigo IS NOT NULL", orderBy: "Codigo DESC",
            top: 10, skip: 0, maxRows: 100));

        Assert.That(result.GetProperty("row_count").GetInt32(), Is.GreaterThan(0));
    }

    private static void AssertReadAsFileFunction(SchemaReader reader, string name)
    {
        RequireTheDefaultCollation();

        var ex = Assert.Throws<ToolInputException>(() => reader.QueryTable(
            "Instrumento", schema: "dbo", columns: null,
            where: $"EXISTS (SELECT 1 FROM sys.[{name}](N'C:/x'))",
            orderBy: null, top: 10, skip: 0, maxRows: 100));

        Assert.That(ex!.Message, Does.StartWith("'where' names ")
            .And.Contain(", which SQL Server reads as sys.dm_os_file_exists, a function that reads a file"));
    }

    /// <summary>
    /// The look-alikes are those of the collation the test servers create the database with (the
    /// default of LocalDB and of the SQL Server container). Under another, SQL Server may read some of
    /// them as other names, and then there is nothing to refuse.
    /// </summary>
    private static void RequireTheDefaultCollation()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT CONVERT(sysname, DATABASEPROPERTYEX(DB_NAME(), 'Collation'));";
        var collation = (string)cmd.ExecuteScalar();
        Assume.That(collation, Is.EqualTo("SQL_Latin1_General_CP1_CI_AS"),
            "The look-alikes in these tests are those of SQL_Latin1_General_CP1_CI_AS.");
    }

    #endregion
}
