// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// Integration tests for SchemaReader against the SQL Server found by <see cref="TestServer"/>.
/// The ElektoMcpTest database is created once per fixture and dropped on teardown.
/// </summary>
[TestFixture]
public class SchemaReaderTests
{
    private static TestDatabase _db = null!;
    private SchemaReader _reader = null!;

    [OneTimeSetUp]
    public static async Task CreateDatabase() => _db = await TestDatabase.CreateAsync();

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    [SetUp]
    public void CreateReader() => _reader = new SchemaReader(_db.ConnectionString, defaultTimeoutSeconds: 30);

    private static JsonElement[] ParseArray(string json) =>
        JsonSerializer.Deserialize<JsonElement[]>(json)!;

    private static JsonElement ParseObject(string json) =>
        JsonSerializer.Deserialize<JsonElement>(json);

    [Test]
    public void GetDatabaseOverview_ReturnsDatabaseName()
    {
        var result = ParseObject(_reader.GetDatabaseOverview());

        Assert.That(result.GetProperty("database_name").GetString(),
            Is.EqualTo(TestDatabase.DatabaseName));
    }

    [TestCase("table_count",     3)]
    [TestCase("view_count",      2)]
    [TestCase("procedure_count", 2)]
    [TestCase("function_count",  3)]
    [TestCase("schema_count",    2)]
    public void GetDatabaseOverview_ObjectCounts_MatchSeedSchema(string property, int expected)
    {
        var result = ParseObject(_reader.GetDatabaseOverview());

        Assert.That(result.GetProperty(property).GetInt32(), Is.EqualTo(expected));
    }

    [Test]
    public void GetDatabaseOverview_SizeMb_IsGreaterThanZero()
    {
        var result = ParseObject(_reader.GetDatabaseOverview());

        Assert.That(result.GetProperty("size_mb").GetDecimal(), Is.GreaterThan(0));
    }

    [TestCase("connected_user")]
    [TestCase("machine_name")]
    [TestCase("instance_name")]
    [TestCase("server_name")]
    public void GetDatabaseOverview_ServerMetadata_IsNotEmpty(string property)
    {
        var result = ParseObject(_reader.GetDatabaseOverview());

        Assert.That(result.GetProperty(property).GetString(), Is.Not.Null.And.Not.Empty);
    }

    [Test]
    public void ListSchemas_ReturnsUserSchemas()
    {
        var rows = ParseArray(_reader.ListSchemas());
        var names = rows.Select(r => r.GetProperty("schema_name").GetString()).ToList();

        Assert.That(names, Has.Member("dbo"));
        Assert.That(names, Has.Member("financeiro"));
    }

    [Test]
    public void ListSchemas_ExcludesSystemSchemas()
    {
        var rows = ParseArray(_reader.ListSchemas());
        var names = rows.Select(r => r.GetProperty("schema_name").GetString()).ToList();

        Assert.That(names, Has.No.Member("sys"));
        Assert.That(names, Has.No.Member("INFORMATION_SCHEMA"));
    }

    [Test]
    public void ListTables_NoFilter_ReturnsBothSchemas()
    {
        var rows = ParseArray(_reader.ListTables(schema: null));
        var names = rows.Select(r => r.GetProperty("table_name").GetString()).ToList();

        Assert.That(names, Has.Member("Instrumento"));
        Assert.That(names, Has.Member("Posicao"));
    }

    [Test]
    public void ListTables_FilterBySchema_ReturnsOnlyThatSchema()
    {
        var rows = ParseArray(_reader.ListTables(schema: "financeiro"));
        var schemas = rows.Select(r => r.GetProperty("schema_name").GetString()).Distinct().ToList();

        Assert.That(schemas, Is.EquivalentTo(new[] { "financeiro" }));
        Assert.That(rows.Select(r => r.GetProperty("table_name").GetString()),
            Has.Member("Posicao"));
    }

    [Test]
    public void ListTables_IncludesApproximateRowCount()
    {
        var rows = ParseArray(_reader.ListTables(schema: "dbo"));
        var instrumento = rows.First(r => r.GetProperty("table_name").GetString() == "Instrumento");

        Assert.That(instrumento.TryGetProperty("row_count_approx", out _), Is.True);
    }

    [Test]
    public void ListTables_NamePattern_WithoutWildcard_MatchesAnywhere()
    {
        var rows = ParseArray(_reader.ListTables(schema: null, namePattern: "Posicao"));
        var names = rows.Select(r => r.GetProperty("table_name").GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(names, Has.Member("Posicao"));
            Assert.That(names, Has.Member("MovimentoPosicao"), "A bare name means 'contains'.");
            Assert.That(names, Has.No.Member("Instrumento"));
        });
    }

    [Test]
    public void ListTables_NamePattern_WithWildcard_IsPassedThroughAsWritten()
    {
        var rows = ParseArray(_reader.ListTables(schema: null, namePattern: "Posicao%"));
        var names = rows.Select(r => r.GetProperty("table_name").GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(names, Has.Member("Posicao"));
            Assert.That(names, Has.No.Member("MovimentoPosicao"), "A leading anchor must be honoured.");
        });
    }

    [Test]
    public void ListViews_NamePattern_Filters()
    {
        var rows = ParseArray(_reader.ListViews(schema: null, namePattern: "Detalhada"));
        var names = rows.Select(r => r.GetProperty("view_name").GetString()).ToList();

        Assert.That(names, Is.EquivalentTo(new[] { "vw_PosicaoDetalhada" }));
    }

    #region FindColumns

    [Test]
    public void FindColumns_MatchesAcrossTablesAndViews()
    {
        var result = ParseObject(_reader.FindColumns("InstrumentoId", schema: null, includeViews: true));
        var matches = result.GetProperty("matches").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(matches.Any(m =>
                m.GetProperty("object_name").GetString() == "Instrumento" &&
                m.GetProperty("object_type").GetString() == "TABLE"), Is.True);
            Assert.That(matches.Any(m =>
                m.GetProperty("object_name").GetString() == "Posicao" &&
                m.GetProperty("object_type").GetString() == "TABLE"), Is.True);
            Assert.That(matches.Any(m =>
                m.GetProperty("object_name").GetString() == "vw_InstrumentosAtivos" &&
                m.GetProperty("object_type").GetString() == "VIEW"), Is.True);
        });
    }

    [Test]
    public void FindColumns_ExcludingViews_ReturnsTablesOnly()
    {
        var result = ParseObject(_reader.FindColumns("InstrumentoId", schema: null, includeViews: false));
        var kinds = result.GetProperty("matches").EnumerateArray()
            .Select(m => m.GetProperty("object_type").GetString())
            .Distinct()
            .ToList();

        Assert.That(kinds, Is.EquivalentTo(new[] { "TABLE" }));
    }

    [Test]
    public void FindColumns_PartialName_MatchesAnywhere()
    {
        var result = ParseObject(_reader.FindColumns("Data", schema: null, includeViews: false));
        var columns = result.GetProperty("matches").EnumerateArray()
            .Select(m => m.GetProperty("column_name").GetString())
            .Distinct()
            .ToList();

        Assert.Multiple(() =>
        {
            Assert.That(columns, Has.Member("DataVencimento"));
            Assert.That(columns, Has.Member("DataRef"));
            Assert.That(columns, Has.Member("DataEvento"));
        });
    }

    [Test]
    public void FindColumns_CarriesTheTypeDeclaration()
    {
        var result = ParseObject(_reader.FindColumns("Observacao", schema: "financeiro", includeViews: false));
        var match = result.GetProperty("matches").EnumerateArray().Single();

        Assert.That(match.GetProperty("type_declaration").GetString(), Is.EqualTo("nvarchar(250)"));
    }

    [Test]
    public void FindColumns_RestrictedToOneSchema()
    {
        var result = ParseObject(_reader.FindColumns("Id", schema: "financeiro", includeViews: false));
        var schemas = result.GetProperty("matches").EnumerateArray()
            .Select(m => m.GetProperty("schema_name").GetString())
            .Distinct()
            .ToList();

        Assert.That(schemas, Is.EquivalentTo(new[] { "financeiro" }));
    }

    [Test]
    public void FindColumns_NoMatch_ReturnsEmptyRatherThanFailing()
    {
        var result = ParseObject(_reader.FindColumns("ColunaQueNaoExiste", schema: null, includeViews: true));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("match_count").GetInt32(), Is.Zero);
            Assert.That(result.GetProperty("matches").GetArrayLength(), Is.Zero);
        });
    }

    [Test]
    public void FindColumns_EmptyPattern_ExplainsWhatIsNeeded()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => _reader.FindColumns("  ", schema: null, includeViews: true));

        Assert.That(ex!.Hint, Does.Contain("column name"));
    }

    #endregion

    [Test]
    public void ListViews_NoFilter_ReturnsBothViews()
    {
        var rows = ParseArray(_reader.ListViews(schema: null));
        var names = rows.Select(r => r.GetProperty("view_name").GetString()).ToList();

        Assert.That(names, Has.Member("vw_InstrumentosAtivos"));
        Assert.That(names, Has.Member("vw_PosicaoDetalhada"));
    }

    [Test]
    public void ListViews_FilterBySchema_ReturnsOnlyThatSchema()
    {
        var rows = ParseArray(_reader.ListViews(schema: "dbo"));

        Assert.That(rows.Select(r => r.GetProperty("schema_name").GetString()),
            Has.All.EqualTo("dbo"));
    }

    [Test]
    public void ListProcedures_ReturnsSp_ObterInstrumento()
    {
        var rows = ParseArray(_reader.ListProcedures(schema: null));
        var names = rows.Select(r => r.GetProperty("procedure_name").GetString()).ToList();

        Assert.That(names, Has.Member("sp_ObterInstrumento"));
    }

    [Test]
    public void ListFunctions_ReturnsBothFunctions()
    {
        var rows = ParseArray(_reader.ListFunctions(schema: null));
        var names = rows.Select(r => r.GetProperty("function_name").GetString()).ToList();

        Assert.That(names, Has.Member("fn_DiasParaVencimento"));
        Assert.That(names, Has.Member("fn_InstrumentosVencendoEm"));
    }

    [TestCase("Resumo", "sp_ResumoPosicao")]
    [TestCase("sp_Obter%", "sp_ObterInstrumento")]
    public void ListProcedures_NamePattern_Filters(string pattern, string expected)
    {
        var rows = ParseArray(_reader.ListProcedures(schema: null, namePattern: pattern));

        Assert.That(rows.Select(r => r.GetProperty("procedure_name").GetString()), Is.EqualTo(new[] { expected }));
    }

    [TestCase("Vencendo", "fn_InstrumentosVencendoEm")]
    [TestCase("%AcimaDe", "fn_PosicoesAcimaDe")]
    public void ListFunctions_NamePattern_Filters(string pattern, string expected)
    {
        var rows = ParseArray(_reader.ListFunctions(schema: null, namePattern: pattern));

        Assert.That(rows.Select(r => r.GetProperty("function_name").GetString()), Is.EqualTo(new[] { expected }));
    }

    [Test]
    public void ListFunctions_ExposesCorrectTypes()
    {
        var rows = ParseArray(_reader.ListFunctions(schema: null));

        var scalar = rows.First(r => r.GetProperty("function_name").GetString() == "fn_DiasParaVencimento");
        var tvf    = rows.First(r => r.GetProperty("function_name").GetString() == "fn_InstrumentosVencendoEm");

        Assert.That(scalar.GetProperty("function_type").GetString(), Is.EqualTo("scalar"));
        Assert.That(tvf.GetProperty("function_type").GetString(),    Is.EqualTo("inline_table"));
    }

    #region GetTableSchema

    [Test]
    public void GetTableSchema_Instrumento_ReturnsAllColumns()
    {
        var result = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var columns = result.GetProperty("columns").EnumerateArray()
            .Select(c => c.GetProperty("column_name").GetString())
            .ToList();

        Assert.That(columns, Is.EquivalentTo(new[]
        {
            "InstrumentoId", "Codigo", "Descricao",
            "DataVencimento", "PrecoCusto", "Ativo"
        }));
    }

    [Test]
    public void GetTableSchema_Instrumento_IdentifiesIdentityColumn()
    {
        var result  = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var idCol   = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "InstrumentoId");

        Assert.That(idCol.GetProperty("is_identity").GetBoolean(), Is.True);
    }

    [Test]
    public void GetTableSchema_Instrumento_ReturnsPrimaryKey()
    {
        var result = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var pks    = result.GetProperty("primary_keys").EnumerateArray()
            .Select(r => r.GetProperty("column_name").GetString())
            .ToList();

        Assert.That(pks, Is.EqualTo(new[] { "InstrumentoId" }));
    }

    [Test]
    public void GetTableSchema_Posicao_ReturnsForeignKey()
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var fks    = result.GetProperty("foreign_keys").EnumerateArray().ToList();

        Assert.That(fks, Has.Count.GreaterThanOrEqualTo(1));
        var fk = fks.First();
        Assert.That(fk.GetProperty("referenced_table").GetString(), Is.EqualTo("Instrumento"));
        Assert.That(fk.GetProperty("column_name").GetString(),      Is.EqualTo("InstrumentoId"));
    }

    [Test]
    public void GetTableSchema_Posicao_ReturnsIndex()
    {
        var result  = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var indexes = result.GetProperty("indexes").EnumerateArray()
            .Select(i => i.GetProperty("index_name").GetString())
            .ToList();

        Assert.That(indexes, Has.Member("IX_Posicao_DataRef"));
    }

    /// <remarks>
    /// The whole point of type_declaration: sys.columns reports nvarchar(250) as max_length 500,
    /// because that field is bytes. Reading it as characters is silent and wrong by a factor of two.
    /// </remarks>
    [TestCase("Instrumento", null,         "Descricao",   "nvarchar(200)", 200)]
    [TestCase("Instrumento", null,         "Codigo",      "varchar(20)",    20)]
    [TestCase("Instrumento", null,         "PrecoCusto",  "decimal(18,6)", null)]
    [TestCase("Instrumento", null,         "DataVencimento", "date",       null)]
    [TestCase("Instrumento", null,         "Ativo",       "bit",           null)]
    [TestCase("Posicao",     "financeiro", "Observacao",  "nvarchar(250)", 250)]
    [TestCase("Posicao",     "financeiro", "Moeda",       "char(3)",         3)]
    [TestCase("MovimentoPosicao", "financeiro", "DataEvento", "datetime2", null)]
    public void GetTableSchema_TypeDeclaration_IsUnambiguous(
        string table, string? schema, string column, string expectedDeclaration, int? expectedChars)
    {
        var result = ParseObject(_reader.GetTableSchema(table, schema));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == column);

        Assert.Multiple(() =>
        {
            Assert.That(col.GetProperty("type_declaration").GetString(), Is.EqualTo(expectedDeclaration));

            var chars = col.GetProperty("max_length_chars");
            if (expectedChars is null)
                Assert.That(chars.ValueKind, Is.EqualTo(JsonValueKind.Null),
                    "A type with no declared length must not report one.");
            else
                Assert.That(chars.GetInt32(), Is.EqualTo(expectedChars));
        });
    }

    [Test]
    public void GetTableSchema_UnicodeColumn_KeepsRawMaxLengthInBytes()
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "Observacao");

        Assert.Multiple(() =>
        {
            // Fidelity to the catalog is kept; it is just no longer the only thing on offer.
            Assert.That(col.GetProperty("max_length").GetInt32(), Is.EqualTo(500));
            Assert.That(col.GetProperty("max_length_chars").GetInt32(), Is.EqualTo(250));
        });
    }

    [TestCase("ValorMercado",   false)]
    [TestCase("ValorPersistido", true)]
    public void GetTableSchema_ComputedColumn_ReportsWhetherItIsPersisted(string column, bool expected)
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == column);

        Assert.Multiple(() =>
        {
            Assert.That(col.GetProperty("is_computed").GetBoolean(), Is.True);
            Assert.That(col.GetProperty("is_persisted").GetBoolean(), Is.EqualTo(expected));
        });
    }

    [Test]
    public void GetTableSchema_PlainColumn_HasNoPersistedFlag()
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "Quantidade");

        Assert.That(col.GetProperty("is_persisted").ValueKind, Is.EqualTo(JsonValueKind.Null));
    }

    [Test]
    public void GetTableSchema_Column_ReturnsEveryExtendedProperty()
    {
        var result = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "PrecoCusto");
        var properties = col.GetProperty("extended_properties");

        Assert.Multiple(() =>
        {
            Assert.That(properties.GetProperty("MS_Description").GetString(), Is.EqualTo("Preço de custo unitário"));
            // The application's own convention, invisible to a reader that only asks for MS_Description.
            Assert.That(properties.GetProperty("PRA_Format").GetString(), Is.EqualTo("{0:N4}"));
        });
    }

    [Test]
    public void GetTableSchema_ColumnWithoutExtendedProperties_ReturnsEmptyMap()
    {
        var result = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var col = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "Ativo");

        Assert.Multiple(() =>
        {
            Assert.That(col.GetProperty("extended_properties").EnumerateObject().Any(), Is.False);
            Assert.That(col.GetProperty("description").ValueKind, Is.EqualTo(JsonValueKind.Null));
        });
    }

    /// <remarks>
    /// In a composite index the column order is the index. Reporting it unordered would be worse than
    /// not reporting it, because it reads as authoritative.
    /// </remarks>
    [Test]
    public void GetTableSchema_CompositeIndex_KeepsKeyColumnOrder()
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var index = result.GetProperty("indexes").EnumerateArray()
            .First(i => i.GetProperty("index_name").GetString() == "IX_Posicao_Composto");

        Assert.That(index.GetProperty("key_columns").GetString(),
            Is.EqualTo("DataRef, InstrumentoId, PosicaoId"));
    }

    [Test]
    public void GetTableSchema_Index_ReportsDeclaredKeyWidth()
    {
        var result = ParseObject(_reader.GetTableSchema("Posicao", schema: "financeiro"));
        var index = result.GetProperty("indexes").EnumerateArray()
            .First(i => i.GetProperty("index_name").GetString() == "IX_Posicao_Composto");

        // date(3) + int(4) + int(4); the number the 900-byte key limit is checked against.
        Assert.That(index.GetProperty("key_length_bytes").GetInt32(), Is.EqualTo(11));
    }

    [Test]
    public void GetTableSchema_ColumnWithDescription_ReturnsExtendedProperty()
    {
        var result  = ParseObject(_reader.GetTableSchema("Instrumento", schema: null));
        var idCol   = result.GetProperty("columns").EnumerateArray()
            .First(c => c.GetProperty("column_name").GetString() == "InstrumentoId");

        Assert.That(idCol.GetProperty("description").GetString(),
            Is.EqualTo("Identificador único do instrumento"));
    }

    #endregion

    [Test]
    public void GetViewDefinition_ReturnsDefinitionText()
    {
        var result     = ParseObject(_reader.GetViewDefinition("vw_InstrumentosAtivos", schema: null));
        var definition = result.GetProperty("definition").EnumerateArray().First();

        Assert.That(definition.GetProperty("definition").GetString(),
            Does.Contain("vw_InstrumentosAtivos"));
    }

    [Test]
    public void GetViewDefinition_ReturnsColumns()
    {
        var result  = ParseObject(_reader.GetViewDefinition("vw_InstrumentosAtivos", schema: null));
        var columns = result.GetProperty("columns").EnumerateArray()
            .Select(c => c.GetProperty("column_name").GetString())
            .ToList();

        Assert.That(columns, Has.Member("Codigo"));
        Assert.That(columns, Has.Member("Descricao"));
    }

    [Test]
    public void GetProcedureDefinition_ReturnsCreateText()
    {
        var rows = ParseArray(_reader.GetProcedureDefinition("sp_ObterInstrumento", schema: null));

        Assert.That(rows, Has.Length.EqualTo(1));
        Assert.That(rows[0].GetProperty("definition").GetString(),
            Does.Contain("sp_ObterInstrumento"));
    }

    [Test]
    public void GetFunctionDefinition_Scalar_ReturnsDefinition()
    {
        var rows = ParseArray(_reader.GetFunctionDefinition("fn_DiasParaVencimento", schema: null));

        Assert.That(rows, Has.Length.EqualTo(1));
        Assert.That(rows[0].GetProperty("definition").GetString(),
            Does.Contain("fn_DiasParaVencimento"));
    }

    [Test]
    public void GetFunctionDefinition_InlineTVF_ReturnsDefinition()
    {
        var rows = ParseArray(_reader.GetFunctionDefinition("fn_InstrumentosVencendoEm", schema: null));

        Assert.That(rows, Has.Length.EqualTo(1));
        Assert.That(rows[0].GetProperty("definition").GetString(),
            Does.Contain("fn_InstrumentosVencendoEm"));
    }

    #region QueryTable

    /// <summary>The rows inside the query_table envelope.</summary>
    private static JsonElement[] Rows(string json) =>
        ParseObject(json).GetProperty("rows").EnumerateArray().ToArray();

    [Test]
    public void QueryTable_DefaultTop_Returns100OrLess()
    {
        var rows = Rows(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: null,
            top: 100, skip: 0, maxRows: 10_000));

        // All 5 seeded rows are returned
        Assert.That(rows, Has.Length.EqualTo(5));
    }

    [Test]
    public void QueryTable_WithWhere_FiltersCorrectly()
    {
        var rows = Rows(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: "Ativo = 1", orderBy: null,
            top: 100, skip: 0, maxRows: 10_000));

        Assert.That(rows, Has.Length.EqualTo(4));
    }

    [Test]
    public void QueryTable_WithColumns_ReturnsOnlySelectedColumns()
    {
        var rows = Rows(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: "Codigo, Descricao", where: null, orderBy: null,
            top: 100, skip: 0, maxRows: 10_000));

        var first = rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(first.TryGetProperty("Codigo",    out _), Is.True);
            Assert.That(first.TryGetProperty("Descricao", out _), Is.True);
            Assert.That(first.TryGetProperty("Ativo",     out _), Is.False);
        });
    }

    /// <remarks>
    /// Reserved words are why columns are bracketed on the way into the SELECT. Worth a test of its
    /// own: a caller has no way to know whether it must quote them, and should not have to.
    /// </remarks>
    [Test]
    public void QueryTable_ColumnNamesThatAreReservedWords_NeedNoQuoting()
    {
        var rows = Rows(_reader.QueryTable(
            "MovimentoPosicao", schema: "financeiro",
            columns: "Tipo, Quantidade", where: null, orderBy: null,
            top: 5, skip: 0, maxRows: 10_000));

        Assert.That(rows[0].TryGetProperty("Tipo", out _), Is.True);
    }

    [Test]
    public void QueryTable_WithTopAndSkip_Paginates()
    {
        var page1 = Rows(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: "InstrumentoId", where: null, orderBy: "InstrumentoId",
            top: 2, skip: 0, maxRows: 10_000));

        var page2 = Rows(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: "InstrumentoId", where: null, orderBy: "InstrumentoId",
            top: 2, skip: 2, maxRows: 10_000));

        var ids1 = page1.Select(r => r.GetProperty("InstrumentoId").GetInt32()).ToList();
        var ids2 = page2.Select(r => r.GetProperty("InstrumentoId").GetInt32()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(ids1, Has.Count.EqualTo(2));
            Assert.That(ids2, Has.Count.EqualTo(2));
            Assert.That(ids1.Intersect(ids2), Is.Empty);
        });
    }

    [Test]
    public void QueryTable_TopExceedsMaxRows_IsClamped()
    {
        // maxRows = 3, top = 100 => at most 3 rows should be returned
        var result = ParseObject(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: null,
            top: 100, skip: 0, maxRows: 3));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("rows").GetArrayLength(), Is.LessThanOrEqualTo(3));
            Assert.That(result.GetProperty("top_applied").GetInt32(), Is.EqualTo(3));
            // The ceiling silently overrode what was asked for, so it is stated.
            Assert.That(result.GetProperty("top_requested").GetInt32(), Is.EqualTo(100));
        });
    }

    /// <remarks>
    /// The point of the envelope. A bare array of 2 rows cannot be told apart from a table that has
    /// 2 rows, and a caller that cannot tell will assert the second.
    /// </remarks>
    [Test]
    public void QueryTable_WhenRowsAreLeftBehind_SaysSo()
    {
        var result = ParseObject(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: "InstrumentoId",
            top: 2, skip: 0, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.True);
            Assert.That(result.GetProperty("row_count").GetInt32(), Is.EqualTo(2));
            Assert.That(result.GetProperty("rows").GetArrayLength(), Is.EqualTo(2),
                "The probe row must never reach the caller.");
        });
    }

    [Test]
    public void QueryTable_WhenEveryRowFits_IsNotTruncated()
    {
        var result = ParseObject(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: null,
            top: 100, skip: 0, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.False);
            Assert.That(result.GetProperty("row_count").GetInt32(), Is.EqualTo(5));
        });
    }

    [Test]
    public void QueryTable_ExactlyAsManyRowsAsRequested_IsNotTruncated()
    {
        // The boundary the probe row exists to get right: 5 rows in the table, top 5.
        var result = ParseObject(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: null,
            top: 5, skip: 0, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("row_count").GetInt32(), Is.EqualTo(5));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void QueryTable_TruncationIsDetectedWhenPaginating()
    {
        var result = ParseObject(_reader.QueryTable(
            "Instrumento", schema: null,
            columns: "InstrumentoId", where: null, orderBy: "InstrumentoId",
            top: 2, skip: 1, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("rows").GetArrayLength(), Is.EqualTo(2));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.True);
            Assert.That(result.GetProperty("skip").GetInt32(), Is.EqualTo(1));
        });
    }

    [Test]
    public void QueryTable_Envelope_NamesTheObjectItRead()
    {
        var result = ParseObject(_reader.QueryTable(
            "Posicao", schema: "financeiro",
            columns: null, where: null, orderBy: null,
            top: 10, skip: 0, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("table").GetProperty("schema").GetString(), Is.EqualTo("financeiro"));
            Assert.That(result.GetProperty("table").GetProperty("name").GetString(), Is.EqualTo("Posicao"));
            Assert.That(result.GetProperty("max_query_rows").GetInt32(), Is.EqualTo(10_000));
        });
    }

    [Test]
    public void QueryTable_InvalidTableIdentifier_Throws() => Assert.Throws<ToolInputException>(() => _reader.QueryTable(
                                                                                        "dbo.Instrumento", schema: null,  // dot in name = invalid
                                                                                        columns: null, where: null, orderBy: null,
                                                                                        top: 10, skip: 0, maxRows: 10_000));

    /// <remarks>
    /// A JSON array is the natural guess for a comma-separated parameter, especially for a caller
    /// whose client could not show it the type. The failure should say exactly that, once.
    /// </remarks>
    [Test]
    public void QueryTable_ColumnsAsJsonArray_ExplainsTheCorrectShape()
    {
        var ex = Assert.Throws<ToolInputException>(() => _reader.QueryTable(
            "Instrumento", schema: null,
            columns: "[\"Codigo\", \"Descricao\"]", where: null, orderBy: null,
            top: 10, skip: 0, maxRows: 10_000));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("columns"));
            Assert.That(ex.Hint, Does.Contain("comma-separated"));
            Assert.That(ex.Example, Is.Not.Null, "A worked example is what turns the retry into a fix.");
        });
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void QueryTable_NonPositiveTop_ExplainsTheDefault(int top)
    {
        var ex = Assert.Throws<ToolInputException>(() => _reader.QueryTable(
            "Instrumento", schema: null,
            columns: null, where: null, orderBy: null,
            top: top, skip: 0, maxRows: 10_000));

        Assert.That(ex!.Hint, Does.Contain("100"));
    }

    [Test]
    public void QueryTable_SchemaFinanceiro_ReturnsRows()
    {
        var rows = Rows(_reader.QueryTable(
            "Posicao", schema: "financeiro",
            columns: null, where: null, orderBy: null,
            top: 100, skip: 0, maxRows: 10_000));

        Assert.That(rows, Has.Length.EqualTo(3));
    }

    [Test]
    public void QueryTable_GroupByAndAggregates_ReturnsAggregatedRows()
    {
        var rows = Rows(_reader.QueryTable(
            table: "Posicao",
            schema: "financeiro",
            columns: null,
            where: null,
            orderBy: "[InstrumentoId]",
            top: 100,
            skip: 0,
            maxRows: 10_000,
            groupBy: "InstrumentoId",
            aggregates: "SUM(Quantidade) AS QuantidadeTotal, MAX(ValorMercado) AS ValorMaximo",
            samplePercent: null));

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Length.EqualTo(3));
            Assert.That(rows[0].TryGetProperty("QuantidadeTotal", out _), Is.True);
        });
    }

    [Test]
    public void QueryTable_WithSampling_ReturnsSubset()
    {
        var rows = Rows(_reader.QueryTable(
            table: "Instrumento",
            schema: "dbo",
            columns: "InstrumentoId",
            where: null,
            orderBy: null,
            top: 100,
            skip: 0,
            maxRows: 10_000,
            groupBy: null,
            aggregates: null,
            samplePercent: 40));

        Assert.That(rows, Has.Length.LessThanOrEqualTo(5));
    }

    [Test]
    public void QueryTable_InvalidAggregate_ExplainsWhatIsAccepted()
    {
        var ex = Assert.Throws<ToolInputException>(() => _reader.QueryTable(
            table: "Instrumento",
            schema: "dbo",
            columns: null,
            where: null,
            orderBy: null,
            top: 10,
            skip: 0,
            maxRows: 10_000,
            groupBy: "Codigo",
            aggregates: "MEDIAN(PrecoCusto)",
            samplePercent: null));

        Assert.That(ex!.Hint, Does.Contain("COUNT"));
    }

    [Test]
    public void QueryTable_SqlError_IsWrappedWithObjectName()
    {
        var ex = Assert.Throws<ToolInputException>(() => _reader.QueryTable(
            table: "Instrumento",
            schema: "dbo",
            columns: "NaoExiste",
            where: null,
            orderBy: null,
            top: 10,
            skip: 0,
            maxRows: 10_000,
            groupBy: null,
            aggregates: null,
            samplePercent: null));

        Assert.That(ex!.Message, Does.Contain("[dbo].[Instrumento]"));
    }

    [Test]
    public void QueryTable_SlowerThanTheTimeout_SaysItTimedOut()
    {
        var reader = new SchemaReader(_db.ConnectionString, defaultTimeoutSeconds: 1);

        // The catalog cross joined with itself three times over cannot be read in a second. A COUNT
        // would not do: SQL Server turns "COUNT(*) > 0" into EXISTS and stops at the first row.
        var call = Task.Run(() => reader.QueryTable(
            "Instrumento", schema: "dbo", columns: null,
            where: "(SELECT MAX(CHECKSUM(a.object_id, b.object_id, c.object_id)) FROM sys.all_objects a "
                   + "CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c) <> 0",
            orderBy: null, top: 10, skip: 0, maxRows: 10_000));

        // Waited for with a limit: a client that never gives up (SqlClient's managed network layer
        // over named pipes has been seen not to) fails the test instead of hanging the run.
        Assert.That(Task.WhenAny(call, Task.Delay(TimeSpan.FromMinutes(1))).Result, Is.SameAs(call),
            "The query neither finished nor timed out within a minute.");
        var ex = Assert.Throws<ToolInputException>(() => call.GetAwaiter().GetResult());

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("The query on [dbo].[Instrumento] timed out (error -2): "));
            Assert.That(ex.Hint, Is.EqualTo(SqlErrorHint.Timeout));
        });
    }

    #endregion

    [Test]
    public void DatabaseThatDoesNotExist_IsARefusedLogin_NotAQueryError()
    {
        var connectionString = new SqlConnectionStringBuilder(_db.ConnectionString)
        {
            InitialCatalog = TestDatabase.DatabaseName + "_DoesNotExist",
            Pooling = false
        }.ConnectionString;

        var ex = Assert.Throws<ConnectionFailedException>(() => new SchemaReader(connectionString).ListSchemas());

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("Could not connect to SQL Server (error 4060): "));
            Assert.That(ex.Hint, Is.EqualTo(SqlErrorHint.Login));
        });
    }

    [Test]
    public void GetDependencyGraph_ReturnsForeignKeyAndSqlDependencies()
    {
        var rows = ParseArray(_reader.GetDependencyGraph("financeiro"));

        Assert.That(rows.Any(r =>
            r.GetProperty("dependency_kind").GetString() == "FOREIGN_KEY" &&
            r.GetProperty("from_object").GetString() == "Posicao" &&
            r.GetProperty("to_object").GetString() == "Instrumento"), Is.True);

        Assert.That(rows.Any(r =>
            r.GetProperty("dependency_kind").GetString() == "SQL_EXPRESSION" &&
            r.GetProperty("from_object").GetString() == "sp_ResumoPosicao"), Is.True);
    }

    [Test]
    public void GetTableUsage_ReturnsModuleAndForeignKeyReferences()
    {
        var usage = ParseObject(_reader.GetTableUsage("Instrumento", "dbo"));

        var fkUsage = usage.GetProperty("foreign_key_usage").EnumerateArray().ToArray();
        var moduleUsage = usage.GetProperty("sql_module_usage").EnumerateArray().ToArray();

        Assert.That(fkUsage.Any(r => r.GetProperty("referencing_object").GetString() == "Posicao"), Is.True);
        Assert.That(moduleUsage.Any(r => r.GetProperty("referencing_object").GetString() == "vw_PosicaoDetalhada"), Is.True);
    }

    [Test]
    public void GetDataProfile_ReturnsNullRatioDistinctAndTopValues()
    {
        var profile = ParseObject(_reader.GetDataProfile("Instrumento", "dbo", "Codigo,DataVencimento", 3));
        var columns = profile.GetProperty("columns").EnumerateArray().ToArray();

        var codigo = columns.First(c => c.GetProperty("column_name").GetString() == "Codigo");
        var vencimento = columns.First(c => c.GetProperty("column_name").GetString() == "DataVencimento");

        Assert.Multiple(() =>
        {
            Assert.That(codigo.GetProperty("distinct_count").GetInt64(), Is.EqualTo(5));
            Assert.That(codigo.GetProperty("top_values").GetArrayLength(), Is.EqualTo(3));
            Assert.That(vencimento.GetProperty("null_count").GetInt64(), Is.EqualTo(1));
            Assert.That(vencimento.GetProperty("null_ratio").GetDecimal(), Is.GreaterThan(0m));
        });
    }

    [Test]
    public void GetIndexHealth_ReturnsDuplicateIndexCandidate()
    {
        var health = ParseObject(_reader.GetIndexHealth("financeiro"));
        var duplicates = health.GetProperty("duplicate_indexes").EnumerateArray().ToArray();

        Assert.That(duplicates.Any(d =>
            d.GetProperty("table_name").GetString() == "Posicao" &&
            d.GetProperty("index_a").GetString() == "IX_Posicao_Instrumento"), Is.True);
    }

    [Test]
    public void GenerateDependencyDot_ReturnsDotAndNodeKinds()
    {
        var graph = ParseObject(_reader.GenerateDependencyDot("financeiro"));
        var dot = graph.GetProperty("dot").GetString();
        var nodes = graph.GetProperty("nodes").EnumerateArray().ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(graph.GetProperty("format").GetString(), Is.EqualTo("dot"));
            Assert.That(dot, Does.Contain("digraph dependencies"));
            Assert.That(dot, Does.Contain("dependency_kind"));
            Assert.That(nodes.Any(n =>
                n.GetProperty("object_name").GetString() == "Posicao" &&
                n.GetProperty("node_kind").GetString() == "TABLE"), Is.True);
            Assert.That(nodes.Any(n =>
                n.GetProperty("object_name").GetString() == "vw_PosicaoDetalhada" &&
                n.GetProperty("node_kind").GetString() == "VIEW"), Is.True);
            Assert.That(nodes.Any(n =>
                n.GetProperty("object_name").GetString() == "sp_ResumoPosicao" &&
                n.GetProperty("node_kind").GetString() == "PROCEDURE"), Is.True);
            Assert.That(nodes.Any(n =>
                n.GetProperty("object_name").GetString() == "fn_PosicoesAcimaDe" &&
                n.GetProperty("node_kind").GetString() == "FUNCTION"), Is.True);
        });
    }

    [Test]
    public void CompareSchemas_ReturnsDifferences()
    {
        var tempDatabase = $"ElektoMcpTest_Compare_{Guid.NewGuid():N}";
        try
        {
            CreateCompareDatabase(tempDatabase);
            var targetConn = _db.ConnectionStringFor(tempDatabase);
            var targetReader = new SchemaReader(targetConn);

            var result = ParseObject(SchemaReader.CompareSchemas(_reader, targetReader, "financeiro", "financeiro"));
            var missing = result.GetProperty("missing_tables_in_target").EnumerateArray().Select(x => x.GetString()).ToList();
            var diffs = result.GetProperty("table_column_differences").EnumerateArray().ToArray();

            Assert.That(missing, Has.Member("financeiro.MovimentoPosicao"));
            Assert.That(diffs.Any(d => d.GetProperty("table_name").GetString() == "financeiro.Posicao"), Is.True);
        }
        finally
        {
            DropDatabaseIfExists(tempDatabase);
        }
    }

    private static void CreateCompareDatabase(string databaseName)
    {
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"CREATE DATABASE [{databaseName}];");

        using var db = new SqlConnection(_db.ConnectionStringFor(databaseName));
        db.Open();

        Execute(db, "CREATE SCHEMA financeiro;");
        Execute(db, """
            CREATE TABLE financeiro.Posicao (
                PosicaoId     INT NOT NULL IDENTITY(1,1),
                InstrumentoId INT NOT NULL,
                Quantidade    DECIMAL(18,4) NOT NULL,
                DataRef       DATE NOT NULL,
                CONSTRAINT PK_Posicao PRIMARY KEY (PosicaoId)
            );
            """);
    }

    private static void DropDatabaseIfExists(string databaseName)
    {
        using var conn = new SqlConnection(_db.ConnectionStringFor("master"));
        conn.Open();

        Execute(conn, $"""
            IF EXISTS (SELECT 1 FROM sys.databases WHERE name = '{databaseName}')
            BEGIN
                ALTER DATABASE [{databaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                DROP DATABASE [{databaseName}];
            END
            """);
    }

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
