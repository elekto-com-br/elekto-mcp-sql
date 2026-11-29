// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// get_table_statistics and get_optimizer_settings against a real server, on a table built for the
/// purpose: 100 dates two days apart under a full-scan statistic, then 300 rows on a date past its last
/// step, which the statistic has not seen. That is the shape of a daily load.
/// </summary>
[TestFixture]
public class StatisticsSchemaReaderTests
{
    private const string Table = "PriceHistory";
    private const string DateStatistic = "IX_PriceHistory_ReferenceDate";
    private const string NoRecomputeStatistic = "ST_PriceHistory_SecurityId";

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

        // The viewer keeps VIEW DEFINITION, so it still sees the table and its statistics, but not their contents.
        if (_db.RestrictedLoginsUnavailable is null)
            Execute(conn, $"DENY SELECT ON dbo.PriceHistory TO [{TestDatabase.ViewerLogin}];");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Statistic(JsonElement result, string name) =>
        result.GetProperty("statistics").EnumerateArray().Single(s => s.GetProperty("name").GetString() == name);

    private static JsonElement Lookup(string value) =>
        Parse(Owner.GetTableStatistics(Table, "dbo", DateStatistic, value)).GetProperty("value_lookup");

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
    public void NoRecomputeStatistic_IsNeverDueForAnAutomaticUpdate()
    {
        var statistic = Statistic(Parse(Owner.GetTableStatistics(Table, "dbo", null, null)), NoRecomputeStatistic);

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("no_recompute").GetBoolean(), Is.True);
            Assert.That(statistic.GetProperty("auto_update_due").GetBoolean(), Is.False);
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

        Assert.Multiple(() =>
        {
            Assert.That(statistic.GetProperty("contents_visible").GetBoolean(), Is.False);
            Assert.That(statistic.GetProperty("rows").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(result.GetProperty("visibility").GetProperty("complete").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void LoginWithNoPermissionOnTheTable_IsToldItIsNotVisible()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => _db.ReaderAs(TestDatabase.NarrowLogin).GetTableStatistics(Table, "dbo", null, null));

        Assert.That(ex!.Message, Does.Contain("visible"));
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

    #endregion

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
