// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// Row counts, sizes and hypothetical indexes, on objects added to the test database: a table of 1,000
/// rows with a LOB column and two nonclustered indexes, alone in its schema, and a hypothetical index on
/// financeiro.Posicao with the same key as two real ones. The LOB column gives the clustered index a
/// second allocation unit, which used to count each row twice.
/// </summary>
[TestFixture]
public class IndexMetadataSchemaReaderTests
{
    private const int NoteRows = 1_000;
    private const string Hypothetical = "IX_Posicao_Instrumento_Hypothetical";

    private static TestDatabase _db = null!;

    private static SchemaReader Reader => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, "CREATE SCHEMA sizes;");
        Execute(conn, """
            CREATE TABLE sizes.Notes (
                NoteId INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_Notes PRIMARY KEY,
                Topic  INT           NOT NULL,
                Body   NVARCHAR(MAX) NULL
            );
            """);
        Execute(conn, $"""
            INSERT INTO sizes.Notes (Topic, Body)
            SELECT TOP ({NoteRows}) n % 50, CONCAT(N'note ', n)
            FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) AS numbers;
            """);
        Execute(conn, "CREATE INDEX IX_Notes_Topic ON sizes.Notes (Topic);");
        Execute(conn, "CREATE INDEX IX_Notes_TopicNote ON sizes.Notes (Topic, NoteId);");
        Execute(conn, $"CREATE INDEX {Hypothetical} ON financeiro.Posicao (InstrumentoId) WITH STATISTICS_ONLY = -1;");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    #region Rows and sizes

    [Test]
    public void ListTables_CountsEachRowOnce_WithALobColumn() =>
        Assert.That(ParseArray(Reader.ListTables("sizes")).Single().GetProperty("row_count_approx").GetInt64(),
            Is.EqualTo(NoteRows));

    [Test]
    public void ListTables_Sizes_MatchWhatTheTableAndItsIndexesReserve()
    {
        var notes = ParseArray(Reader.ListTables("sizes")).Single();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT CAST(SUM(CASE WHEN index_id IN (0, 1) THEN reserved_page_count ELSE 0 END) * 8.0 / 1024 AS DECIMAL(18,2)),
                   CAST(SUM(CASE WHEN index_id > 1 THEN reserved_page_count ELSE 0 END) * 8.0 / 1024 AS DECIMAL(18,2))
            FROM sys.dm_db_partition_stats
            WHERE object_id = OBJECT_ID('sizes.Notes');
            """;
        using var reserved = cmd.ExecuteReader();
        reserved.Read();

        Assert.Multiple(() =>
        {
            Assert.That(notes.GetProperty("index_mb").GetDecimal(), Is.GreaterThan(0m));
            Assert.That(notes.GetProperty("data_mb").GetDecimal(), Is.EqualTo(reserved.GetDecimal(0)));
            Assert.That(notes.GetProperty("index_mb").GetDecimal(), Is.EqualTo(reserved.GetDecimal(1)));
        });
    }

    [Test]
    public void SchemaSummary_CountsEachRowOnce_AndSizesTheIndexesApart()
    {
        var summary = ParseArray(Reader.GetSchemaSummary("sizes")).Single();
        var data = summary.GetProperty("data_mb").GetDecimal();
        var index = summary.GetProperty("index_mb").GetDecimal();

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("row_count_approx").GetInt64(), Is.EqualTo(NoteRows));
            Assert.That(index, Is.GreaterThan(0m));
            Assert.That(summary.GetProperty("total_mb").GetDecimal(), Is.EqualTo(data + index).Within(0.01m));
        });
    }

    #endregion

    #region Hypothetical indexes

    [Test]
    public void TableSchema_LeavesOutHypotheticalIndexes()
    {
        var names = ParseObject(Reader.GetTableSchema("Posicao", "financeiro")).GetProperty("indexes")
            .EnumerateArray().Select(i => i.GetProperty("index_name").GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(names, Has.Member("IX_Posicao_Instrumento"));
            Assert.That(names, Has.No.Member(Hypothetical));
        });
    }

    [Test]
    public void IndexHealth_ListsHypotheticalIndexesApart()
    {
        var health = ParseObject(Reader.GetIndexHealth("financeiro"));
        var pairs = health.GetProperty("duplicate_indexes").EnumerateArray()
            .Select(d => (d.GetProperty("index_a").GetString(), d.GetProperty("index_b").GetString()))
            .ToList();
        var hypothetical = health.GetProperty("hypothetical_indexes").EnumerateArray().ToList();
        var unused = health.GetProperty("unused_indexes");

        Assert.Multiple(() =>
        {
            Assert.That(pairs, Has.Member(("IX_Posicao_Instrumento", "IX_Posicao_Instrumento_Duplicado")));
            Assert.That(pairs.Any(p => p.Item1 == Hypothetical || p.Item2 == Hypothetical), Is.False);
            Assert.That(hypothetical, Has.Count.EqualTo(1));
            Assert.That(hypothetical[0].GetProperty("table_name").GetString(), Is.EqualTo("Posicao"));
            Assert.That(hypothetical[0].GetProperty("index_name").GetString(), Is.EqualTo(Hypothetical));
            Assert.That(hypothetical[0].GetProperty("key_cols").GetString(), Is.EqualTo("InstrumentoId"));
            Assert.That(health.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.StartsWith("hypothetical_indexes lists"));
            // Null without VIEW SERVER STATE; the owner of a test database has it.
            if (unused.ValueKind == JsonValueKind.Array)
                Assert.That(unused.EnumerateArray().Select(u => u.GetProperty("index_name").GetString()),
                    Has.No.Member(Hypothetical));
        });
    }

    [Test]
    public void IndexHealth_WithoutHypotheticalIndexes_HasNoNoteAboutThem()
    {
        var health = ParseObject(Reader.GetIndexHealth("sizes"));

        Assert.Multiple(() =>
        {
            Assert.That(health.GetProperty("hypothetical_indexes").GetArrayLength(), Is.Zero);
            Assert.That(health.TryGetProperty("notes", out _), Is.False);
        });
    }

    #endregion

    private static JsonElement[] ParseArray(string json) => JsonSerializer.Deserialize<JsonElement[]>(json)!;

    private static JsonElement ParseObject(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
