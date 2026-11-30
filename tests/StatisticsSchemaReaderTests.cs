// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Text.Json;
using Elekto.Mcp.Sql.Configuration;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Elekto.Mcp.Sql.Tools;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// get_table_statistics and get_optimizer_settings against a real server, on a table built for the
/// purpose: 100 dates two days apart under a full-scan statistic, then 300 rows on a date past its last
/// step, which the statistic has not seen. That is the shape of a daily load. Smaller tables beside it
/// hold a statistic exactly at its threshold, keys whose lookup needs more than a plain conversion, a
/// statistic whose column names run past 4,000 characters, a column of NULLs alone and a hypothetical
/// index.
/// </summary>
[TestFixture]
public class StatisticsSchemaReaderTests
{
    private const string Table = "PriceHistory";
    private const string DateStatistic = "IX_PriceHistory_ReferenceDate";
    private const string NoRecomputeStatistic = "ST_PriceHistory_SecurityId";
    private const string FilteredStatistic = "ST_PriceHistory_LastLoad";

    // Two words in simplified Chinese, written as code points so that this file stays ASCII; under
    // Chinese_PRC_CI_AS they sort fa wen, ying wen, zhong wen.
    private const string Fawen = "法文";
    private const string Yingwen = "英文";
    private const string Zhongwen = "中文";

    /// <summary>32 column names of 125 characters each: 4,062 characters once joined.</summary>
    private static readonly string[] WideColumns =
        Enumerable.Range(1, 32).Select(i => $"C{i:D2}{new string('x', 122)}").ToArray();

    /// <summary>The largest value in dbo.LongText, 254 characters long.</summary>
    private static readonly string LongestBody = "k020" + new string('z', 250);

    private static TestDatabase _db = null!;

    private static SchemaReader Owner => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, """
            CREATE TABLE dbo.PriceHistory (
                PriceHistoryId INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_PriceHistory PRIMARY KEY,
                ReferenceDate  DATE          NOT NULL,
                SecurityId     INT           NOT NULL,
                Price          DECIMAL(18,6) NOT NULL
            );
            """);
        // 200 rows on each of 100 dates two days apart, so no date between two steps exists in the data.
        Execute(conn, """
            INSERT INTO dbo.PriceHistory (ReferenceDate, SecurityId, Price)
            SELECT DATEADD(DAY, 2 * (n % 100), '2025-01-01'), n % 50, n * 0.01
            FROM (SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) numbers;
            """);
        Execute(conn, $"CREATE INDEX {DateStatistic} ON dbo.PriceHistory (ReferenceDate);");
        Execute(conn, $"UPDATE STATISTICS dbo.PriceHistory {DateStatistic} WITH FULLSCAN;");
        Execute(conn, $"CREATE STATISTICS {NoRecomputeStatistic} ON dbo.PriceHistory (SecurityId) WITH FULLSCAN, NORECOMPUTE;");
        // The next load, two days past the last step: the statistics count it only as modifications.
        Execute(conn, """
            INSERT INTO dbo.PriceHistory (ReferenceDate, SecurityId, Price)
            SELECT '2025-07-20', n % 50, 1
            FROM (SELECT TOP (300) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) numbers;
            """);
        // A filtered statistic over that load alone (identities past the first 20,000): 300 rows over 50
        // securities, 6 rows per value.
        Execute(conn, $"CREATE STATISTICS {FilteredStatistic} ON dbo.PriceHistory (SecurityId) WHERE PriceHistoryId > 20000 WITH FULLSCAN;");

        // 1,000 rows under two statistics of one column, then 700 more: exactly the threshold of both
        // (500 + 20%, below SQRT(1000 * 1000)), which only the NORECOMPUTE one may not act on.
        Execute(conn, "CREATE TABLE dbo.StatisticsDue (Bucket INT NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.StatisticsDue (Bucket)
            SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) % 10
            FROM sys.all_objects a CROSS JOIN sys.all_objects b;
            """);
        Execute(conn, "CREATE STATISTICS ST_StatisticsDue_Bucket ON dbo.StatisticsDue (Bucket) WITH FULLSCAN;");
        Execute(conn, "CREATE STATISTICS ST_StatisticsDue_Frozen ON dbo.StatisticsDue (Bucket) WITH FULLSCAN, NORECOMPUTE;");
        Execute(conn, """
            INSERT INTO dbo.StatisticsDue (Bucket)
            SELECT TOP (700) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) % 10
            FROM sys.all_objects a CROSS JOIN sys.all_objects b;
            """);

        // The largest key, twice, is the last step whatever the histogram merges below it.
        Execute(conn, "CREATE TABLE dbo.BinaryKeys (Code VARBINARY(16) NOT NULL);");
        Execute(conn, "INSERT INTO dbo.BinaryKeys (Code) VALUES (0x0001), (0x00FF), (0xAB01), (0xAB01);");
        Execute(conn, "CREATE STATISTICS ST_BinaryKeys_Code ON dbo.BinaryKeys (Code) WITH FULLSCAN;");

        // A collation of another code page (936) than the database's: two words, so two steps.
        Execute(conn, "CREATE TABLE dbo.ForeignText (Word VARCHAR(10) COLLATE Chinese_PRC_CI_AS NOT NULL);");
        Execute(conn, $"INSERT INTO dbo.ForeignText (Word) VALUES (N'{Fawen}'), (N'{Zhongwen}');");
        Execute(conn, "CREATE STATISTICS ST_ForeignText_Word ON dbo.ForeignText (Word) WITH FULLSCAN;");

        // Types whose conversion rounds: decimal to its scale, datetime to 1/300 of a second.
        Execute(conn, "CREATE TABLE dbo.Amounts (Amount DECIMAL(18,2) NOT NULL, StampedAt DATETIME NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.Amounts (Amount, StampedAt)
            VALUES (12.30, '2026-11-27T14:30:00'), (12.35, '2026-11-27T14:30:00.007');
            """);
        Execute(conn, "CREATE STATISTICS ST_Amounts_Amount ON dbo.Amounts (Amount) WITH FULLSCAN;");
        Execute(conn, "CREATE STATISTICS ST_Amounts_StampedAt ON dbo.Amounts (StampedAt) WITH FULLSCAN;");

        // Values longer than the 200 characters SQL Server keeps of an nvarchar(max) key.
        Execute(conn, "CREATE TABLE dbo.LongText (Body NVARCHAR(MAX) NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.LongText (Body)
            SELECT N'k' + RIGHT(N'00' + CAST(n AS NVARCHAR(3)), 3) + REPLICATE(N'z', 250)
            FROM (SELECT TOP (20) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) numbers;
            """);
        Execute(conn, "CREATE STATISTICS ST_LongText_Body ON dbo.LongText (Body) WITH FULLSCAN;");

        // Keys beyond System.Decimal: decimal(38, 0) from 2^96 up.
        Execute(conn, "CREATE TABLE dbo.BigNumbers (Big DECIMAL(38,0) NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.BigNumbers (Big)
            SELECT CAST(79228162514264337593543950336 AS DECIMAL(38,0)) + n
            FROM (SELECT TOP (10) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n FROM sys.all_objects) numbers;
            """);
        Execute(conn, "CREATE STATISTICS ST_BigNumbers_Big ON dbo.BigNumbers (Big) WITH FULLSCAN;");

        Execute(conn, $"CREATE TABLE dbo.WideStatistic ({string.Join(", ", WideColumns.Select(c => $"[{c}] INT NULL"))});");
        Execute(conn, $"CREATE STATISTICS ST_WideStatistic ON dbo.WideStatistic ({string.Join(", ", WideColumns.Select(c => $"[{c}]"))});");

        // A column of NULLs alone, whose histogram is one NULL step that sys.dm_db_stats_histogram leaves out.
        Execute(conn, "CREATE TABLE dbo.NullsOnly (Code INT NULL);");
        Execute(conn, "INSERT INTO dbo.NullsOnly (Code) SELECT TOP (50) NULL FROM sys.all_objects;");
        Execute(conn, "CREATE STATISTICS ST_NullsOnly_Code ON dbo.NullsOnly (Code) WITH FULLSCAN;");

        // Text keys that differ only by a leading space, and the empty string: three steps.
        Execute(conn, "CREATE TABLE dbo.Codes (Code VARCHAR(10) NOT NULL);");
        Execute(conn, "INSERT INTO dbo.Codes (Code) VALUES (''), (''), (' A'), ('A'), ('A'), ('A');");
        Execute(conn, "CREATE STATISTICS ST_Codes_Code ON dbo.Codes (Code) WITH FULLSCAN;");

        // A hypothetical index, as the Database Engine Tuning Advisor leaves them: statistics, and no index.
        Execute(conn, "CREATE INDEX IX_Amounts_Hypothetical ON dbo.Amounts (Amount) WITH STATISTICS_ONLY = -1;");

        if (_db.RestrictedLoginsUnavailable is null)
        {
            // The viewer keeps VIEW DEFINITION, so it still sees the table and its statistics, but not their contents.
            Execute(conn, $"DENY SELECT ON dbo.PriceHistory TO [{TestDatabase.ViewerLogin}];");
            // The reader can SELECT across the database but not this table, which SQL Server then hides from it.
            Execute(conn, $"DENY SELECT ON dbo.StatisticsDue TO [{TestDatabase.ReaderLogin}];");
        }
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Statistic(JsonElement result, string name) =>
        result.GetProperty("statistics").EnumerateArray().Single(s => s.GetProperty("name").GetString() == name);

    private static JsonElement Lookup(string value) =>
        Parse(Owner.GetTableStatistics(Table, "dbo", DateStatistic, value)).GetProperty("value_lookup");

    private static JsonElement Lookup(string table, string statistic, string value) =>
        Parse(Owner.GetTableStatistics(table, "dbo", statistic, value)).GetProperty("value_lookup");

    #region get_table_statistics

    [Test]
    public void ListsEveryStatistic_WithWhereItCameFrom()
    {
        var result = Parse(Owner.GetTableStatistics(Table, null, null, null));

        Assert.Multiple(() =>
        {
            Assert.That(Statistic(result, "PK_PriceHistory").GetProperty("origin").GetString(), Is.EqualTo("index"));
            Assert.That(Statistic(result, DateStatistic).GetProperty("origin").GetString(), Is.EqualTo("index"));
            Assert.That(Statistic(result, NoRecomputeStatistic).GetProperty("origin").GetString(), Is.EqualTo("user_created"));
            Assert.That(Statistic(result, DateStatistic).GetProperty("columns").GetString(), Is.EqualTo("ReferenceDate"));
            Assert.That(result.GetProperty("table").GetProperty("row_count").GetInt64(), Is.EqualTo(20_300));
        });
    }

    [Test]
    public void DateStatistic_ReportsItsSampleModificationsAndHistogramBounds()
    {
        var statistic = Statistic(Parse(Owner.GetTableStatistics(Table, "dbo", null, null)), DateStatistic);

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("contents_visible").GetBoolean(), Is.True);
            Assert.That(statistic.GetProperty("rows").GetInt64(), Is.EqualTo(20_000));
            Assert.That(statistic.GetProperty("sample_percent").GetDouble(), Is.EqualTo(100));
            Assert.That(statistic.GetProperty("modification_counter").GetInt64(), Is.EqualTo(300));
            Assert.That(statistic.GetProperty("histogram_low").GetString(), Is.EqualTo("2025-01-01"));
            Assert.That(statistic.GetProperty("histogram_high").GetString(), Is.EqualTo("2025-07-18"));
        });
    }

    [Test]
    public void DateStatistic_SaysHowFarItIsFromTheAutomaticUpdate()
    {
        var result = Parse(Owner.GetTableStatistics(Table, "dbo", null, null));
        var compatibilityLevel = result.GetProperty("database").GetProperty("compatibility_level").GetInt32();
        var expected = SchemaReader.AutoUpdateThreshold(20_000, dynamic: compatibilityLevel >= 130);
        var statistic = Statistic(result, DateStatistic);

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("auto_update_threshold").GetInt64(), Is.EqualTo(expected));
            Assert.That(statistic.GetProperty("modifications_until_auto_update").GetInt64(), Is.EqualTo(expected - 300));
            Assert.That(statistic.GetProperty("auto_update_due").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void NoRecomputeStatistic_CountsDownToNothing_AndIsNeverDue()
    {
        var statistic = Statistic(Parse(Owner.GetTableStatistics(Table, "dbo", null, null)), NoRecomputeStatistic);

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("no_recompute").GetBoolean(), Is.True);
            Assert.That(statistic.GetProperty("modifications_until_auto_update").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(statistic.GetProperty("auto_update_due").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void StatisticAtItsThreshold_IsDue_UnlessItIsNoRecompute()
    {
        var result = Parse(Owner.GetTableStatistics("StatisticsDue", "dbo", null, null));
        var due = Statistic(result, "ST_StatisticsDue_Bucket");
        var frozen = Statistic(result, "ST_StatisticsDue_Frozen");

        Assert.Multiple(() =>
        {
            Assert.That(due.GetProperty("modification_counter").GetInt64(), Is.EqualTo(700));
            Assert.That(due.GetProperty("auto_update_threshold").GetInt64(), Is.EqualTo(700));
            Assert.That(due.GetProperty("modifications_until_auto_update").GetInt64(), Is.EqualTo(0));
            Assert.That(due.GetProperty("auto_update_due").GetBoolean(), Is.True);
            Assert.That(frozen.GetProperty("modification_counter").GetInt64(), Is.EqualTo(700));
            Assert.That(frozen.GetProperty("modifications_until_auto_update").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(frozen.GetProperty("auto_update_due").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void WideStatistic_ListsAllItsColumns()
    {
        var statistic = Statistic(Parse(Owner.GetTableStatistics("WideStatistic", "dbo", null, null)), "ST_WideStatistic");

        Assert.That(statistic.GetProperty("columns").GetString(), Is.EqualTo(string.Join(", ", WideColumns)));
    }

    [Test]
    public void DecimalKeysBeyondSystemDecimal_AreListedWithAllTheirDigits()
    {
        var result = Parse(Owner.GetTableStatistics("BigNumbers", "dbo", "ST_BigNumbers_Big", "79228162514264337593543950345"));
        var statistic = Statistic(result, "ST_BigNumbers_Big");

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("histogram_low").GetString(), Is.EqualTo("79228162514264337593543950336"));
            Assert.That(statistic.GetProperty("histogram_high").GetString(), Is.EqualTo("79228162514264337593543950345"));
            Assert.That(result.GetProperty("value_lookup").GetProperty("position").GetString(), Is.EqualTo("on_step"));
        });
    }

    [Test]
    public void Histogram_EndsOnTheLastDateTheStatisticSaw_AndCarriesTheDensityVector()
    {
        var histogram = Parse(Owner.GetTableStatistics(Table, "dbo", DateStatistic, null)).GetProperty("histogram");
        var steps = histogram.GetProperty("steps").EnumerateArray().ToList();
        var density = histogram.GetProperty("density_vector").EnumerateArray().First();

        Assert.Multiple(() =>
        {
            Assert.That(histogram.GetProperty("leading_column").GetString(), Is.EqualTo("ReferenceDate"));
            Assert.That(histogram.GetProperty("type_declaration").GetString(), Is.EqualTo("date"));
            Assert.That(histogram.GetProperty("steps_shown").GetString(), Is.EqualTo("all"));
            Assert.That(steps, Has.Count.InRange(2, 201));
            Assert.That(histogram.GetProperty("step_count").GetInt32(), Is.EqualTo(steps.Count));
            Assert.That(histogram.GetProperty("step_columns")[1].GetString(), Is.EqualTo("range_high_key"));
            Assert.That(steps[^1][1].GetString(), Is.EqualTo("2025-07-18"));
            Assert.That(density.GetProperty("columns").GetString(), Is.EqualTo("ReferenceDate"));
            Assert.That(density.GetProperty("all_density").GetDouble(), Is.EqualTo(0.01).Within(1e-6));
        });
    }

    [Test]
    public void FilteredStatistic_CountsRowsPerValueOverTheRowsOfItsFilter()
    {
        var density = Parse(Owner.GetTableStatistics(Table, "dbo", FilteredStatistic, null))
            .GetProperty("histogram").GetProperty("density_vector").EnumerateArray().First();

        Assert.Multiple(() =>
        {
            Assert.That(density.GetProperty("all_density").GetDouble(), Is.EqualTo(0.02).Within(1e-6));
            // 300 rows over 50 securities, not the table's 20,300.
            Assert.That(density.GetProperty("average_rows_per_value").GetDouble(), Is.EqualTo(6).Within(0.01));
        });
    }

    [Test]
    public void Histogram_WithAValue_ShowsOnlyTheStepsAroundIt()
    {
        var histogram = Parse(Owner.GetTableStatistics(Table, "dbo", DateStatistic, "2025-07-20")).GetProperty("histogram");
        var steps = histogram.GetProperty("steps").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(steps, Has.Count.LessThanOrEqualTo(7));
            Assert.That(steps.Count, Is.LessThan(histogram.GetProperty("step_count").GetInt32()));
            Assert.That(steps[^1][1].GetString(), Is.EqualTo("2025-07-18"));
            Assert.That(histogram.GetProperty("steps_shown").GetString(), Does.Contain("around the value"));
        });
    }

    [TestCase("2025-07-20", "above_last_step")]
    [TestCase("2025-07-18", "on_step")]
    [TestCase("2025-01-01", "on_step")]
    [TestCase("2024-12-31", "below_first_step")]
    [TestCase("2025-01-02", "inside_step")]
    public void Value_IsPlacedInTheHistogram(string value, string position) =>
        Assert.That(Lookup(value).GetProperty("position").GetString(), Is.EqualTo(position));

    [Test]
    public void Value_OnAStep_CarriesItsEqualRows() =>
        Assert.That(Lookup("2025-07-18").GetProperty("equal_rows").GetDouble(), Is.EqualTo(200));

    [Test]
    public void Value_PastTheLastStep_CarriesTheModifications() =>
        Assert.That(Lookup("2025-07-20").GetProperty("modification_counter").GetInt64(), Is.EqualTo(300));

    [Test]
    public void Value_ThatIsNotOfTheColumnType_FailsNamingTheType()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => Owner.GetTableStatistics(Table, "dbo", DateStatistic, "yesterday"));

        Assert.That(ex!.Message, Does.Contain("date"));
    }

    [Test]
    public void Value_InABinaryColumn_IsReadAsHexadecimal()
    {
        var lookup = Lookup("BinaryKeys", "ST_BinaryKeys_Code", "0xAB01");

        Assert.Multiple(() =>
        {
            Assert.That(lookup.GetProperty("position").GetString(), Is.EqualTo("on_step"));
            Assert.That(lookup.GetProperty("equal_rows").GetDouble(), Is.EqualTo(2));
        });
    }

    [Test]
    public void Value_InABinaryColumn_WithoutThePrefix_FailsSayingHowToWriteIt()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => Owner.GetTableStatistics("BinaryKeys", "dbo", "ST_BinaryKeys_Code", "AB01"));

        Assert.That(ex!.Hint, Does.Contain("0x"));
    }

    [Test]
    public void Value_InAColumnOfAnotherCodePage_IsComparedInIt()
    {
        var lookup = Lookup("ForeignText", "ST_ForeignText_Word", Yingwen);

        Assert.Multiple(() =>
        {
            Assert.That(lookup.GetProperty("position").GetString(), Is.EqualTo("inside_step"));
            Assert.That(lookup.GetProperty("range_low_exclusive").GetString(), Is.EqualTo(Fawen));
            Assert.That(lookup.GetProperty("range_high_exclusive").GetString(), Is.EqualTo(Zhongwen));
        });
    }

    [Test]
    public void Value_InAColumnOfAnotherCodePage_FindsItsOwnStep()
    {
        var lookup = Lookup("ForeignText", "ST_ForeignText_Word", Zhongwen);

        Assert.Multiple(() =>
        {
            Assert.That(lookup.GetProperty("position").GetString(), Is.EqualTo("on_step"));
            Assert.That(lookup.GetProperty("step").GetInt32(), Is.EqualTo(2));
        });
    }

    [TestCase("ABCDEFGHIJK", TestName = "Value_LongerThanTheColumn_IsRefused")]
    [TestCase("ก", TestName = "Value_WithACharacterTheCodePageLacks_IsRefused")]
    public void Value_ThatNoRowCanHold_IsRefused(string value)
    {
        var ex = Assert.Throws<ToolInputException>(
            () => Owner.GetTableStatistics("ForeignText", "dbo", "ST_ForeignText_Word", value));

        Assert.That(ex!.Message, Does.Contain("changes when converted"));
    }

    [TestCase("12.35")]
    [TestCase("12.350")]
    public void Value_ThatTheDecimalTypeHolds_IsFound(string value) =>
        Assert.That(Lookup("Amounts", "ST_Amounts_Amount", value).GetProperty("position").GetString(), Is.EqualTo("on_step"));

    [Test]
    public void Value_WithMoreDecimalsThanTheType_FailsSayingHowSqlServerReadsIt()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => Owner.GetTableStatistics("Amounts", "dbo", "ST_Amounts_Amount", "12.345"));

        Assert.That(ex!.Message, Does.Contain("'12.35'"));
    }

    [Test]
    public void Value_WithACommaForDecimals_IsRefused() =>
        Assert.Throws<ToolInputException>(() => Owner.GetTableStatistics("Amounts", "dbo", "ST_Amounts_Amount", "12,35"));

    [Test]
    public void Value_ThatDatetimeWouldRound_IsRefused() =>
        Assert.Throws<ToolInputException>(
            () => Owner.GetTableStatistics("Amounts", "dbo", "ST_Amounts_StampedAt", "2026-11-27T14:30:00.001"));

    [Test]
    public void DatetimeKey_IsWrittenTheWayItCanBeLookedUp()
    {
        var result = Parse(Owner.GetTableStatistics("Amounts", "dbo", "ST_Amounts_StampedAt", "2026-11-27T14:30:00.007"));

        Assert.Multiple(() =>
        {
            Assert.That(Statistic(result, "ST_Amounts_StampedAt").GetProperty("histogram_high").GetString(),
                Is.EqualTo("2026-11-27T14:30:00.007"));
            Assert.That(result.GetProperty("value_lookup").GetProperty("position").GetString(), Is.EqualTo("on_step"));
        });
    }

    [Test]
    public void Value_LongerThanTheKeysOfAMaxColumn_IsComparedByWhatTheKeysKeep()
    {
        var result = Parse(Owner.GetTableStatistics("LongText", "dbo", "ST_LongText_Body", LongestBody));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("value_lookup").GetProperty("position").GetString(), Is.EqualTo("on_step"));
            Assert.That(result.GetProperty("histogram").GetProperty("key_truncation").GetString(),
                Does.Contain("200 characters"));
        });
    }

    [Test]
    public void ColumnOfNullsOnly_HasTheOneStepTheListingCounts()
    {
        var result = Parse(Owner.GetTableStatistics("NullsOnly", "dbo", "ST_NullsOnly_Code", "5"));
        var histogram = result.GetProperty("histogram");
        var step = histogram.GetProperty("steps")[0];

        Assert.Multiple(() =>
        {
            Assert.That(Statistic(result, "ST_NullsOnly_Code").GetProperty("steps").GetInt32(), Is.EqualTo(1));
            Assert.That(histogram.GetProperty("step_count").GetInt32(), Is.EqualTo(1));
            Assert.That(step[1].ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(step[3].GetDouble(), Is.EqualTo(50));
            Assert.That(result.GetProperty("value_lookup").GetProperty("position").GetString(), Is.EqualTo("no_histogram"));
        });
    }

    [Test]
    public void HypotheticalIndex_IsNotListedAsAnIndex_NorEverDue()
    {
        var result = Parse(Owner.GetTableStatistics("Amounts", "dbo", null, null));
        var hypothetical = Statistic(result, "IX_Amounts_Hypothetical");

        Assert.Multiple(() =>
        {
            Assert.That(hypothetical.GetProperty("origin").GetString(), Is.EqualTo("hypothetical_index"));
            Assert.That(hypothetical.GetProperty("modifications_until_auto_update").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(hypothetical.GetProperty("auto_update_due").GetBoolean(), Is.False);
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("Queries compile without them"));
        });
    }

    [Test]
    public void TableWithoutHypotheticalIndexes_HasNoNoteAboutThem()
    {
        var result = Parse(Owner.GetTableStatistics("Codes", "dbo", null, null));
        var notes = result.TryGetProperty("notes", out var list)
            ? list.EnumerateArray().Select(n => n.GetString()).ToList()
            : [];

        Assert.That(notes, Has.None.Contains("hypothetical_index"));
    }

    [TestCase(" ", 1, 2, TestName = "Value_OfSpaces_FindsTheEmptyString")]
    [TestCase(" A", 2, 1, TestName = "Value_WithALeadingSpace_FindsItsOwnKey")]
    [TestCase("A", 3, 3, TestName = "Value_WithoutTheSpace_FindsAnotherKey")]
    public void TextValue_IsLookedUpAsWritten(string value, int step, int equalRows)
    {
        var lookup = Lookup("Codes", "ST_Codes_Code", value);

        Assert.Multiple(() =>
        {
            Assert.That(lookup.GetProperty("position").GetString(), Is.EqualTo("on_step"));
            Assert.That(lookup.GetProperty("step").GetInt32(), Is.EqualTo(step));
            Assert.That(lookup.GetProperty("equal_rows").GetDouble(), Is.EqualTo(equalRows));
        });
    }

    [Test]
    public void Tool_PassesTheValueOnAsWritten()
    {
        // The tool, not the reader, is where a value used to be trimmed, so this goes through it.
        var file = Path.Combine(Path.GetTempPath(), $"elekto-mcp-sql-test-{Guid.NewGuid():N}.json");
        File.WriteAllText(file, JsonSerializer.Serialize(new Dictionary<string, string> { ["Test"] = _db.ConnectionString }));
        try
        {
            var tools = new SqlTools(new ConnectionRegistry(file));
            var spaced = Parse(tools.get_table_statistics("Test", "Codes", "dbo", "ST_Codes_Code", " A"));
            var blank = Parse(tools.get_table_statistics("Test", "Codes", "dbo", "ST_Codes_Code", " "));

            Assert.Multiple(() =>
            {
                Assert.That(spaced.GetProperty("value_lookup").GetProperty("equal_rows").GetDouble(), Is.EqualTo(1));
                Assert.That(blank.GetProperty("value_lookup").GetProperty("step").GetInt32(), Is.EqualTo(1));
            });
        }
        finally
        {
            File.Delete(file);
        }
    }

    [Test]
    public void BlankValue_InAColumnThatIsNotText_IsRefused()
    {
        // SQL Server would read it as 1900-01-01 and look that date up.
        var ex = Assert.Throws<ToolInputException>(() => Owner.GetTableStatistics(Table, "dbo", DateStatistic, " "));

        Assert.That(ex!.Message, Does.Contain("blank"));
    }

    [Test]
    public void Value_WithoutAStatistic_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.GetTableStatistics(Table, "dbo", null, "2025-07-20"));

    [Test]
    public void UnknownStatistic_FailsListingTheOnesThatExist()
    {
        var ex = Assert.Throws<ToolInputException>(() => Owner.GetTableStatistics(Table, "dbo", "IX_Missing", null));

        Assert.That(ex!.Hint, Does.Contain(DateStatistic));
    }

    [Test]
    public void UnknownTable_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.GetTableStatistics("NoSuchTable", "dbo", null, null));

    [Test]
    public void Reader_ReadsTheContents()
    {
        var result = Parse(_db.ReaderAs(TestDatabase.ReaderLogin).GetTableStatistics(Table, "dbo", DateStatistic, null));

        Assert.Multiple(() =>
        {
            Assert.That(Statistic(result, DateStatistic).GetProperty("contents_visible").GetBoolean(), Is.True);
            Assert.That(result.GetProperty("histogram").GetProperty("step_count").GetInt32(), Is.GreaterThan(0));
        });
    }

    [Test]
    public void LoginDeniedSelect_SeesTheStatistics_AndIsToldTheirContentsAreHidden()
    {
        var result = Parse(_db.ReaderAs(TestDatabase.ViewerLogin).GetTableStatistics(Table, "dbo", null, null));
        var statistic = Statistic(result, DateStatistic);
        var visibility = result.GetProperty("visibility");

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("contents_visible").GetBoolean(), Is.False);
            Assert.That(statistic.GetProperty("rows").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(visibility.GetProperty("complete").GetBoolean(), Is.False);
            // It already holds db_datareader: the note names the DENY, and nothing sends it to
            // check_permissions, which would find nothing missing.
            Assert.That(visibility.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("DENY"));
            Assert.That(visibility.TryGetProperty("hint", out _), Is.False);
        });
    }

    [Test]
    public void LoginWithNoPermissionOnTheTable_IsToldItIsNotVisible()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => _db.ReaderAs(TestDatabase.NarrowLogin).GetTableStatistics(Table, "dbo", null, null));

        Assert.That(ex!.Message, Does.Contain("visible"));
    }

    [Test]
    public void TableHiddenByADeny_IsNotSaidToBeMissing()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => _db.ReaderAs(TestDatabase.ReaderLogin).GetTableStatistics("StatisticsDue", "dbo", null, null));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Hint, Does.Contain("DENY"));
            Assert.That(ex.Hint, Does.Not.Contain("so this one does not exist"));
        });
    }

    #endregion

    #region get_optimizer_settings

    [Test]
    public void Settings_ReportTheCompatibilityLevelAndTheEstimatorItImplies()
    {
        int expected;
        using (var conn = new SqlConnection(_db.ConnectionString))
        {
            conn.Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT compatibility_level FROM sys.databases WHERE database_id = DB_ID();";
            expected = Convert.ToInt32(cmd.ExecuteScalar());
        }

        var database = Parse(Owner.GetOptimizerSettings()).GetProperty("database");

        Assert.Multiple(() =>
        {
            Assert.That(database.GetProperty("compatibility_level").GetInt32(), Is.EqualTo(expected));
            Assert.That(database.GetProperty("cardinality_estimator").GetProperty("model").GetInt32(),
                Is.EqualTo(expected >= 120 ? expected : 70));
        });
    }

    [Test]
    public void Settings_ListTheScopedConfigurations()
    {
        var names = Parse(Owner.GetOptimizerSettings()).GetProperty("scoped_configurations")
            .EnumerateArray().Select(c => c.GetProperty("name").GetString()).ToList();

        Assert.That(names, Does.Contain("MAXDOP").And.Contain("LEGACY_CARDINALITY_ESTIMATION"));
    }

    [Test]
    public void Settings_ReportTheServerParallelismOptions()
    {
        var names = Parse(Owner.GetOptimizerSettings()).GetProperty("server").GetProperty("configurations")
            .EnumerateArray().Select(c => c.GetProperty("name").GetString()).ToList();

        Assert.That(names, Does.Contain("cost threshold for parallelism").And.Contain("max degree of parallelism"));
    }

    [Test]
    public void Settings_AsAReader_AnswerEachSection_OrSayItCouldNotBeRead()
    {
        var result = Parse(_db.ReaderAs(TestDatabase.ReaderLogin).GetOptimizerSettings());
        var unavailable = new List<string?>();
        if (result.GetProperty("visibility").TryGetProperty("unavailable", out var list))
            unavailable.AddRange(list.EnumerateArray().Select(u => u.GetProperty("section").GetString()));

        var queryStore = result.GetProperty("database").GetProperty("query_store");
        var configurations = result.GetProperty("server").GetProperty("configurations");

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("database").GetProperty("compatibility_level").GetInt32(), Is.GreaterThan(0));
            Assert.That(queryStore.ValueKind != JsonValueKind.Null || unavailable.Contains("query_store"), Is.True);
            Assert.That(configurations.ValueKind != JsonValueKind.Null || unavailable.Contains("server_configurations"), Is.True);
        });
    }

    [Test]
    public void Settings_InMaster_SayWhyThereIsNoQueryStore()
    {
        var master = new SqlConnectionStringBuilder(_db.ConnectionString) { InitialCatalog = "master" }.ConnectionString;
        var result = Parse(new SchemaReader(master).GetOptimizerSettings());

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("database").GetProperty("query_store").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("master or tempdb"));
        });
    }

    #endregion

    #region Sections that fail

    [Test]
    public void Section_ThatTimesOut_IsListedAsAFailure_AndTheConnectionStaysUsable()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var slow = conn.CreateCommand();
        slow.CommandText = "WAITFOR DELAY '00:00:05'; SELECT 1 AS one;";
        slow.CommandTimeout = 1;
        var unavailable = new List<SchemaReader.UnavailableSection>();

        var rows = SchemaReader.TryDmvSection(slow, "slow_section", unavailable);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Is.Null);
            Assert.That(unavailable.Single().ErrorNumber, Is.EqualTo(-2));
            Assert.That(unavailable.Single().Denied, Is.False);
            Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
            Assert.That(Scalar(conn, "SELECT 1;"), Is.EqualTo(1));
            Assert.That(SchemaReader.UnavailableNotes(unavailable, "needs a grant").Single(),
                Does.Contain("other than a missing permission"));
        });
    }

    [Test]
    public void Section_WhoseConnectionIsLost_FailsTheCall()
    {
        using var admin = new SqlConnection(_db.ConnectionString);
        admin.Open();
        Assume.That(Scalar(admin, "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'ALTER ANY CONNECTION');"), Is.EqualTo(1),
            "Ending another session needs ALTER ANY CONNECTION.");

        // No pool to hand the dead connection back from, and no retry to reconnect it unseen.
        var victimConnection = new SqlConnectionStringBuilder(_db.ConnectionString) { Pooling = false, ConnectRetryCount = 0 };
        using var victim = new SqlConnection(victimConnection.ConnectionString);
        victim.Open();
        var session = Scalar(victim, "SELECT @@SPID;");
        Execute(admin, $"KILL {session};");
        for (var i = 0; i < 50 && Scalar(admin, $"SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE session_id = {session};") > 0; i++)
            Thread.Sleep(100);

        using var query = victim.CreateCommand();
        query.CommandText = "SELECT 1 AS one;";
        var unavailable = new List<SchemaReader.UnavailableSection>();

        Assert.Throws<SqlException>(() => SchemaReader.TryDmvSection(query, "lost_section", unavailable));
        Assert.That(unavailable, Is.Empty);
    }

    #endregion

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static int Scalar(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt32(cmd.ExecuteScalar());
    }
}
