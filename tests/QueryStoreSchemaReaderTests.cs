// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// The Query Store tools against a real Query Store. One parameterized query runs three times on a
/// clustered scan, then an index arrives that covers it and it runs three more times on a seek: the
/// same query with two plans, the shape of a plan change. A procedure runs too, so that a query can be
/// found by the module that runs it.
/// </summary>
[TestFixture]
public class QueryStoreSchemaReaderTests
{
    /// <summary>A column alias found only in the probe query's text, so a text search finds that query alone.</summary>
    private const string Marker = "QsProbeTotal";

    private const string ProbeQuery =
        $"SELECT SecurityId, SUM(Price) AS {Marker} FROM dbo.QuoteHistory WHERE ReferenceDate >= @d GROUP BY SecurityId";

    private static TestDatabase _db = null!;
    private static long _probeQueryId;

    private static SchemaReader Owner => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, """
            ALTER DATABASE CURRENT SET QUERY_STORE = ON
                (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL, INTERVAL_LENGTH_MINUTES = 1);
            """);
        Execute(conn, "ALTER DATABASE CURRENT SET QUERY_STORE CLEAR;");
        Execute(conn, """
            CREATE TABLE dbo.QuoteHistory (
                QuoteHistoryId INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_QuoteHistory PRIMARY KEY,
                ReferenceDate  DATE          NOT NULL,
                SecurityId     INT           NOT NULL,
                Price          DECIMAL(18,6) NOT NULL
            );
            """);
        Execute(conn, """
            INSERT INTO dbo.QuoteHistory (ReferenceDate, SecurityId, Price)
            SELECT DATEADD(DAY, n % 100, '2025-01-01'), n % 50, n * 0.01
            FROM (SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) numbers;
            """);
        Execute(conn, """
            CREATE PROCEDURE dbo.QuoteTotals @d DATE AS
            SELECT SecurityId, SUM(Price) AS ProcedureTotal FROM dbo.QuoteHistory WHERE ReferenceDate >= @d GROUP BY SecurityId;
            """);

        RunProbe(conn, times: 3);
        Execute(conn, "CREATE INDEX IX_QuoteHistory_Covering ON dbo.QuoteHistory (ReferenceDate) INCLUDE (SecurityId, Price);");
        RunProbe(conn, times: 3);
        Execute(conn, "EXEC dbo.QuoteTotals @d = '2025-04-09';");
        Execute(conn, "EXEC dbo.QuoteTotals @d = '2025-04-09';");

        var found = Parse(Owner.FindQueryStoreQueries(Marker, null, null, 7, 20)).GetProperty("queries");
        _probeQueryId = found[0].GetProperty("query_id").GetInt64();
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static void RunProbe(SqlConnection conn, int times)
    {
        for (var i = 0; i < times; i++)
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = ProbeQuery;
            cmd.Parameters.Add(new SqlParameter("@d", System.Data.SqlDbType.Date) { Value = new DateTime(2025, 4, 9) });
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) { }
        }
    }

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement History(string granularity = "day") =>
        Parse(Owner.GetQueryStoreHistory(_probeQueryId, 7, granularity));

    private static long PlanWithOperator(string physicalOp)
    {
        foreach (var plan in History().GetProperty("plans").EnumerateArray())
        {
            var id = plan.GetProperty("plan_id").GetInt64();
            var operators = Parse(Owner.GetQueryPlanSummary(id, 40)).GetProperty("statements")[0].GetProperty("operators");
            if (operators.EnumerateArray().Any(o => o.GetProperty("physical_op").GetString() == physicalOp)) return id;
        }
        Assert.Fail($"No plan of the probe query has a {physicalOp}.");
        return 0;
    }

    #region find_query_store_queries

    [Test]
    public void Find_ByText_FindsTheProbeWithBothPlansAndAllItsExecutions()
    {
        var result = Parse(Owner.FindQueryStoreQueries(Marker, null, null, 7, 20));
        var query = result.GetProperty("queries")[0];

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(1));
            Assert.That(query.GetProperty("plan_count").GetInt32(), Is.EqualTo(2));
            Assert.That(query.GetProperty("executions").GetInt64(), Is.EqualTo(6));
            Assert.That(query.GetProperty("query_text").GetString(), Does.Contain(Marker));
            Assert.That(result.GetProperty("query_store").GetProperty("actual_state").GetString(), Is.EqualTo("READ_WRITE"));
        });
    }

    [Test]
    public void Find_ByProcedure_FindsItsStatement()
    {
        var query = Parse(Owner.FindQueryStoreQueries(null, "QuoteTotals", "dbo", 7, 20)).GetProperty("queries")[0];

        Assert.Multiple(() =>
        {
            Assert.That(query.GetProperty("object").GetString(), Is.EqualTo("dbo.QuoteTotals"));
            Assert.That(query.GetProperty("executions").GetInt64(), Is.EqualTo(2));
        });
    }

    [Test]
    public void Find_WithoutFilters_ListsWhatRan_AndSaysWhenItCutTheList()
    {
        var result = Parse(Owner.FindQueryStoreQueries(null, null, null, 7, 1));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(1));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.True);
        });
    }

    [Test]
    public void Find_ByAnUnknownProcedure_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.FindQueryStoreQueries(null, "NoSuchProcedure", null, 7, 20));

    #endregion

    #region get_query_store_history

    [Test]
    public void History_ListsBothPlans_WithTheirCompileTimes()
    {
        var result = History();
        var plans = result.GetProperty("plans").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("plan_count").GetInt32(), Is.EqualTo(2));
            Assert.That(plans.Select(p => p.GetProperty("executions_in_window").GetInt64()), Is.EqualTo(new long[] { 3, 3 }));
            Assert.That(plans.All(p => p.GetProperty("initial_compile_start_time").ValueKind == JsonValueKind.String), Is.True);
        });
    }

    [Test]
    public void History_HasARowPerPlanAndBucket_UnderItsColumnNames()
    {
        var result = History();
        var columns = result.GetProperty("row_columns").EnumerateArray().Select(c => c.GetString()).ToList();
        var rows = result.GetProperty("rows").EnumerateArray().ToList();
        var executions = columns.IndexOf("executions");
        var planId = columns.IndexOf("plan_id");

        Assert.Multiple(() =>
        {
            Assert.That(columns[0], Is.EqualTo("bucket_start"));
            // One row per plan and day; a run that straddles midnight would add a day.
            Assert.That(rows.Select(r => r[planId].GetInt64()).Distinct().Count(), Is.EqualTo(2));
            Assert.That(rows.Sum(r => r[executions].GetInt64()), Is.EqualTo(6));
            Assert.That(result.GetProperty("rows_truncated").GetBoolean(), Is.False);
        });
    }

    [TestCase("hour")]
    [TestCase("interval")]
    public void History_ByFinerBuckets_StillCountsEveryExecution(string granularity)
    {
        var result = History(granularity);
        var executions = result.GetProperty("row_columns").EnumerateArray().Select(c => c.GetString()).ToList().IndexOf("executions");

        Assert.That(result.GetProperty("rows").EnumerateArray().Sum(r => r[executions].GetInt64()), Is.EqualTo(6));
    }

    [Test]
    public void History_DecodesTheSetOptionsTheQueryCompiledWith()
    {
        var settings = History().GetProperty("query").GetProperty("context_settings");

        Assert.Multiple(() =>
        {
            Assert.That(settings.GetProperty("on").EnumerateArray().Select(o => o.GetString()),
                Does.Contain("ANSI_NULLS").And.Contain("QUOTED_IDENTIFIER"));
            Assert.That(settings.GetProperty("set_options").GetInt64(), Is.GreaterThan(0));
        });
    }

    [Test]
    public void History_OfAnUnknownQuery_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.GetQueryStoreHistory(999_999_999, 7, "day"));

    [Test]
    public void History_ByAnUnknownGranularity_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.GetQueryStoreHistory(_probeQueryId, 7, "week"));

    #endregion

    #region list_query_store_regressions

    [Test]
    public void Regressions_ByPlanCount_FindTheProbe_AndItsTwoRecentPlans()
    {
        var queries = Parse(Owner.ListQueryStoreRegressions(24, 7, "duration", 2, "plan_count", 20))
            .GetProperty("queries").EnumerateArray().ToList();
        var probe = queries.Single(q => q.GetProperty("query_id").GetInt64() == _probeQueryId);

        Assert.Multiple(() =>
        {
            Assert.That(probe.GetProperty("plan_count").GetInt32(), Is.EqualTo(2));
            Assert.That(probe.GetProperty("recent_executions").GetInt64(), Is.EqualTo(6));
            Assert.That(probe.GetProperty("recent_plans").GetArrayLength(), Is.EqualTo(2));
            Assert.That(probe.GetProperty("plans_compiled_in_recent_window").GetArrayLength(), Is.EqualTo(2));
            Assert.That(probe.GetProperty("query_text").GetString(), Does.Contain(Marker));
        });
    }

    [Test]
    public void Regressions_WithNoHistory_ReportNoneRatherThanFailing()
    {
        // Everything here ran in the last minutes, so the window before the recent one is empty.
        var result = Parse(Owner.ListQueryStoreRegressions(24, 7, "cpu", 2, "regression", 20));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(result.GetProperty("unit").GetString(), Is.EqualTo("ms"));
        });
    }

    [TestCase("bogus", "regression")]
    [TestCase("duration", "bogus")]
    public void Regressions_ByAnUnknownMetricOrOrder_Fail(string metric, string orderBy) =>
        Assert.Throws<ToolInputException>(() => Owner.ListQueryStoreRegressions(24, 7, metric, 2, orderBy, 20));

    [Test]
    public void Regressions_WithTopOutOfRange_Fail() =>
        Assert.Throws<ToolInputException>(() => Owner.ListQueryStoreRegressions(24, 7, "duration", 2, "regression", 0));

    #endregion

    #region get_query_plan_summary

    [Test]
    public void PlanSummary_OfTheCoveredPlan_ShowsTheSeekAndTheCompiledValue()
    {
        var statement = Parse(Owner.GetQueryPlanSummary(PlanWithOperator("Index Seek"), 40)).GetProperty("statements")[0];
        var seek = statement.GetProperty("operators").EnumerateArray()
            .Single(o => o.GetProperty("physical_op").GetString() == "Index Seek");

        Assert.Multiple(() =>
        {
            Assert.That(seek.GetProperty("object").GetString(), Does.Contain("IX_QuoteHistory_Covering"));
            Assert.That(seek.GetProperty("access").GetString(), Is.EqualTo("seek"));
            Assert.That(seek.GetProperty("seek_predicate").GetString(), Does.Contain("ReferenceDate"));
            Assert.That(statement.GetProperty("parameters")[0].GetProperty("compiled_value").GetString(), Does.Contain("2025-04-09"));
            Assert.That(statement.GetProperty("statistics_used").GetArrayLength(), Is.GreaterThan(0));
        });
    }

    [Test]
    public void PlanSummary_OfTheFirstPlan_ShowsTheScanAndItsPredicate()
    {
        var statement = Parse(Owner.GetQueryPlanSummary(PlanWithOperator("Clustered Index Scan"), 40)).GetProperty("statements")[0];
        var scan = statement.GetProperty("operators").EnumerateArray()
            .Single(o => o.GetProperty("physical_op").GetString() == "Clustered Index Scan");

        Assert.Multiple(() =>
        {
            Assert.That(scan.GetProperty("access").GetString(), Is.EqualTo("scan"));
            Assert.That(scan.GetProperty("predicate").GetString(), Does.Contain("ReferenceDate"));
            Assert.That(scan.GetProperty("table_rows").GetDouble(), Is.EqualTo(20000));
        });
    }

    [Test]
    public void PlanSummary_OfAnUnknownPlan_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(999_999_999, 40));

    #endregion

    #region Permissions

    [Test]
    public void Reader_WithoutTheDatabaseStatePermission_IsToldWhichGrantAddsIt()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => _db.ReaderAs(TestDatabase.ReaderLogin).FindQueryStoreQueries(Marker, null, null, 7, 20));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("VIEW DATABASE"));
            Assert.That(ex.Hint, Does.Contain("GRANT VIEW DATABASE").And.Contain(TestDatabase.ReaderLogin));
        });
    }

    [Test]
    public void Reader_CheckPermissions_MarksTheQueryStoreUnavailable_WithItsGrant()
    {
        var report = Parse(_db.ReaderAs(TestDatabase.ReaderLogin).CheckPermissions());
        var area = report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == "query_store");

        Assert.Multiple(() =>
        {
            Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
            Assert.That(area.GetProperty("grant").GetString(), Does.StartWith("GRANT VIEW DATABASE"));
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
