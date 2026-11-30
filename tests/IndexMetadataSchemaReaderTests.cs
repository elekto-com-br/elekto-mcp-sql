// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// Row counts, sizes, hypothetical and duplicate indexes, on objects added to the test database: a table
/// of 1,000 rows with a LOB column and two nonclustered indexes, alone in its schema; a hypothetical index
/// on financeiro.Posicao with the same key as two real ones; and, in the schema pairs, indexes that are
/// duplicates and indexes that only look alike. The LOB column gives the clustered index a second
/// allocation unit, which used to count each row twice.
/// </summary>
[TestFixture]
public class IndexMetadataSchemaReaderTests
{
    private const int NoteRows = 1_000;
    private const string Hypothetical = "IX_Posicao_Instrumento_Hypothetical";

    /// <summary>36 column names of 120 characters: past 4,000 characters once joined.</summary>
    private static readonly string[] WideColumns =
        Enumerable.Range(1, 36).Select(i => $"W{i:D2}{new string('w', 117)}").ToArray();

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

        Execute(conn, "CREATE SCHEMA pairs;");
        Execute(conn, """
            CREATE TABLE pairs.Orders (
                OrderId    INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_Orders PRIMARY KEY,
                Status     CHAR(1)       NOT NULL,
                CustomerId INT           NOT NULL,
                Amount     DECIMAL(18,2) NOT NULL,
                Placed     DATE          NOT NULL,
                Doc        XML           NULL
            );
            """);
        // Each pair is created in the order the report lists it: the lower index_id comes as index_a.
        Execute(conn, "CREATE INDEX IX_Orders_Open ON pairs.Orders (CustomerId) WHERE Status = 'O';");
        Execute(conn, "CREATE INDEX IX_Orders_Closed ON pairs.Orders (CustomerId) WHERE Status = 'C';");
        Execute(conn, "CREATE INDEX IX_Orders_OpenAgain ON pairs.Orders (CustomerId) WHERE Status = 'O';");
        Execute(conn, "CREATE UNIQUE INDEX UX_Orders_CustomerPlaced ON pairs.Orders (CustomerId, Placed);");
        Execute(conn, "CREATE INDEX IX_Orders_CustomerPlaced ON pairs.Orders (CustomerId, Placed);");
        Execute(conn, "CREATE INDEX IX_Orders_AmountStatusPlaced ON pairs.Orders (Amount) INCLUDE (Status, Placed);");
        Execute(conn, "CREATE INDEX IX_Orders_AmountPlacedStatus ON pairs.Orders (Amount) INCLUDE (Placed, Status);");
        Execute(conn, "CREATE INDEX IX_Orders_CustomerAmountDown ON pairs.Orders (CustomerId ASC, Amount DESC);");
        Execute(conn, "CREATE INDEX IX_Orders_CustomerAmount ON pairs.Orders (CustomerId ASC, Amount ASC);");
        Execute(conn, "CREATE INDEX IX_Orders_PlacedUp ON pairs.Orders (Placed ASC);");
        Execute(conn, "CREATE INDEX IX_Orders_PlacedDown ON pairs.Orders (Placed DESC);");
        Execute(conn, "CREATE PRIMARY XML INDEX PXML_Orders_Doc ON pairs.Orders (Doc);");
        Execute(conn, "CREATE XML INDEX SXML_Orders_Doc ON pairs.Orders (Doc) USING XML INDEX PXML_Orders_Doc FOR PATH;");

        Execute(conn, "CREATE SCHEMA wide;");
        Execute(conn, $"""
            CREATE TABLE wide.Wide (
                WideId INT NOT NULL CONSTRAINT PK_Wide PRIMARY KEY,
                {string.Join(", ", WideColumns.Select(c => $"[{c}] INT NULL"))}
            );
            """);
        Execute(conn, $"CREATE INDEX IX_Wide_All ON wide.Wide (WideId) INCLUDE ({string.Join(", ", WideColumns.Select(c => $"[{c}]"))});");
        Execute(conn, $"CREATE INDEX IX_Wide_AllReversed ON wide.Wide (WideId) INCLUDE ({string.Join(", ", Enumerable.Reverse(WideColumns).Select(c => $"[{c}]"))});");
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

    #region Duplicate indexes

    [TestCase("pairs", "IX_Orders_Open", "IX_Orders_OpenAgain", TestName = "Duplicates_WithTheSameFilter_ArePaired")]
    [TestCase("pairs", "UX_Orders_CustomerPlaced", "IX_Orders_CustomerPlaced",
        TestName = "Duplicates_OneUniqueAndOneNot_ArePaired")]
    [TestCase("pairs", "IX_Orders_AmountStatusPlaced", "IX_Orders_AmountPlacedStatus",
        TestName = "Duplicates_IncludingTheSameColumnsInAnotherOrder_ArePaired")]
    [TestCase("pairs", "IX_Orders_PlacedUp", "IX_Orders_PlacedDown", TestName = "Duplicates_WithEveryKeyReversed_ArePaired")]
    [TestCase("wide", "IX_Wide_All", "IX_Wide_AllReversed", TestName = "Duplicates_WithLongListsOfIncludedColumns_ArePaired")]
    public void Duplicates_ArePaired(string schema, string a, string b) =>
        Assert.That(PairNames(schema), Has.Member((a, b)));

    [TestCase("IX_Orders_Open", "IX_Orders_Closed", TestName = "Indexes_WithDifferentFilters_AreNotPaired")]
    [TestCase("IX_Orders_CustomerAmountDown", "IX_Orders_CustomerAmount", TestName = "Indexes_WithSomeKeysReversed_AreNotPaired")]
    [TestCase("PXML_Orders_Doc", "SXML_Orders_Doc", TestName = "XmlIndexes_AreNotPaired")]
    public void Indexes_ThatOnlyLookAlike_AreNotPaired(string a, string b)
    {
        var names = PairNames("pairs");

        Assert.That(names, Has.No.Member((a, b)).And.No.Member((b, a)));
    }

    [Test]
    public void Duplicates_SayWhichIndexIsUnique()
    {
        var pair = Pair("UX_Orders_CustomerPlaced", "IX_Orders_CustomerPlaced");

        Assert.Multiple(() =>
        {
            Assert.That(pair.GetProperty("index_a_is_unique").GetBoolean(), Is.True);
            Assert.That(pair.GetProperty("index_b_is_unique").GetBoolean(), Is.False);
            Assert.That(pair.GetProperty("index_a_type").GetString(), Is.EqualTo("NONCLUSTERED"));
            Assert.That(pair.GetProperty("index_b_type").GetString(), Is.EqualTo("NONCLUSTERED"));
        });
    }

    [Test]
    public void Duplicates_WithAFilter_SayIt() =>
        Assert.That(Pair("IX_Orders_Open", "IX_Orders_OpenAgain").GetProperty("filter_definition").GetString(),
            Is.EqualTo("([Status]='O')"));

    [Test]
    public void Duplicates_ListTheirIncludedColumnsByName() =>
        Assert.That(Pair("IX_Orders_AmountStatusPlaced", "IX_Orders_AmountPlacedStatus").GetProperty("include_cols").GetString(),
            Is.EqualTo("Placed,Status"));

    [Test]
    public void TableSchema_WithALongListOfIncludedColumns_ListsThemAll()
    {
        var index = ParseObject(Reader.GetTableSchema("Wide", "wide")).GetProperty("indexes").EnumerateArray()
            .Single(i => i.GetProperty("index_name").GetString() == "IX_Wide_All");

        Assert.That(index.GetProperty("included_columns").GetString()!.Split(", "), Is.EqualTo(WideColumns));
    }

    private static List<(string?, string?)> PairNames(string schema) =>
        ParseObject(Reader.GetIndexHealth(schema)).GetProperty("duplicate_indexes").EnumerateArray()
            .Select(p => (p.GetProperty("index_a").GetString(), p.GetProperty("index_b").GetString()))
            .ToList();

    private static JsonElement Pair(string a, string b) =>
        ParseObject(Reader.GetIndexHealth("pairs")).GetProperty("duplicate_indexes").EnumerateArray()
            .Single(p => p.GetProperty("index_a").GetString() == a && p.GetProperty("index_b").GetString() == b);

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
