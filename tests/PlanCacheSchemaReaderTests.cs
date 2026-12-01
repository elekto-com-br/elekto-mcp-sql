// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// find_cached_queries and the plan_handle of get_query_plan_summary against a real plan cache: a parameterized
/// query that runs three times, a procedure of two statements that runs twice, and a query sent from master that
/// names this database's table, which belongs to master; then the logins without the server permission, with it
/// denied, and with it.
/// </summary>
[TestFixture]
public class PlanCacheSchemaReaderTests
{
    /// <summary>A column alias found only in the parameterized query's text, so a text search finds that one alone.</summary>
    private const string Marker = "CacheParamMarker";

    private const string FromMasterMarker = "CacheFromMasterMarker";

    private static TestDatabase _db = null!;

    private static SchemaReader Owner => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, "CREATE TABLE dbo.CacheProbe (Id INT NOT NULL CONSTRAINT PK_CacheProbe PRIMARY KEY, D DATE NOT NULL, V INT NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.CacheProbe (Id, D, V)
            SELECT n, DATEADD(DAY, n % 50, '2025-01-01'), n % 7
            FROM (SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) numbers;
            """);
        Execute(conn, """
            CREATE PROCEDURE dbo.CacheProc @d DATE AS
            SET NOCOUNT ON;
            SELECT COUNT(*) AS CacheProcFirst FROM dbo.CacheProbe WHERE D = @d;
            SELECT MAX(V) AS CacheProcSecond FROM dbo.CacheProbe WHERE D > @d;
            """);

        Execute(conn, "CREATE PROCEDURE dbo.CacheRecompiled @d DATE WITH RECOMPILE AS SELECT COUNT(*) AS CacheRecompiledCount FROM dbo.CacheProbe WHERE D = @d;");
        Execute(conn, """
            CREATE PROCEDURE dbo.CacheStatementRecompile @d DATE AS
            SELECT COUNT(*) AS CacheEveryRun FROM dbo.CacheProbe WHERE D = @d OPTION (RECOMPILE);
            """);
        for (var i = 0; i < 3; i++) Execute(conn, "EXEC dbo.CacheStatementRecompile @d = '2025-01-10';");

        for (var i = 0; i < 3; i++) Run(conn, $"SELECT COUNT(*) AS {Marker} FROM dbo.CacheProbe WHERE D = @d");
        Execute(conn, "EXEC dbo.CacheProc @d = '2025-01-10';");
        Execute(conn, "EXEC dbo.CacheProc @d = '2025-01-10';");
        Execute(conn, "EXEC dbo.CacheRecompiled @d = '2025-01-10';");

        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"SELECT COUNT(*) AS {FromMasterMarker} FROM [{TestDatabase.DatabaseName}].dbo.CacheProbe WHERE V = 5;");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static void Run(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(new SqlParameter("@d", System.Data.SqlDbType.Date) { Value = new DateTime(2025, 1, 10) });
        using var reader = cmd.ExecuteReader();
        while (reader.Read()) { }
    }

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Find(string? text, string? objectName = null, string? schema = null, string orderBy = "duration", int top = 20) =>
        Parse(Owner.FindCachedQueries(text, objectName, schema, orderBy, top));

    private static JsonElement ProcedureStatement(string marker) =>
        Find(null, "CacheProc", "dbo").GetProperty("queries").EnumerateArray()
            .Single(q => q.GetProperty("statement_text").GetString()!.Contains(marker));

    private static JsonElement Summary(JsonElement statement, bool whole = false, int number = 0) =>
        Parse(Owner.GetQueryPlanSummary(0, statement.GetProperty("plan_handle").GetString(),
            whole ? 0 : statement.GetProperty("statement_start_offset").GetInt32(),
            whole ? -1 : statement.GetProperty("statement_end_offset").GetInt32(),
            number, 40));

    #region find_cached_queries

    [Test]
    public void Find_ByText_FindsTheStatementWithItsExecutions()
    {
        var result = Find(Marker);
        var query = result.GetProperty("queries")[0];

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(1));
            Assert.That(query.GetProperty("executions").GetInt64(), Is.EqualTo(3));
            Assert.That(query.GetProperty("statement_text").GetString(), Does.Contain(Marker));
            Assert.That(query.GetProperty("plan_handle").GetString(), Does.StartWith("0x"));
            Assert.That(query.GetProperty("object").ValueKind, Is.EqualTo(JsonValueKind.Null), "a prepared statement runs in no module");
            foreach (var field in new[] { "avg_duration_ms", "max_duration_ms", "last_cpu_ms", "avg_logical_reads", "last_dop" })
                Assert.That(query.GetProperty(field).ValueKind, Is.EqualTo(JsonValueKind.Number), field);
            Assert.That(query.GetProperty("creation_time").ValueKind, Is.EqualTo(JsonValueKind.String));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.False);
        });
    }

    [Test]
    public void Find_ByProcedure_ListsItsStatements_AndTheModuleTotals()
    {
        var result = Find(null, "CacheProc", "dbo");
        var statements = result.GetProperty("queries").EnumerateArray().ToList();
        var module = result.GetProperty("module_stats").EnumerateArray().Single();

        Assert.Multiple(() =>
        {
            Assert.That(statements.Select(s => s.GetProperty("object").GetString()).Distinct(), Is.EqualTo(new[] { "dbo.CacheProc" }));
            Assert.That(statements.Count(s => s.GetProperty("statement_text").GetString()!.Contains("CacheProcFirst")), Is.EqualTo(1));
            Assert.That(statements.Count(s => s.GetProperty("statement_text").GetString()!.Contains("CacheProcSecond")), Is.EqualTo(1));
            Assert.That(statements.All(s => s.GetProperty("executions").GetInt64() == 2), Is.True);
            Assert.That(module.GetProperty("kind").GetString(), Is.EqualTo("procedure"));
            Assert.That(module.GetProperty("executions").GetInt64(), Is.EqualTo(2));
            Assert.That(module.GetProperty("plan_handle").GetString(), Does.StartWith("0x"));
        });
    }

    [Test]
    public void Find_ByAProcedureCreatedWithRecompile_SaysTheCacheNeverHoldsIt()
    {
        var result = Find(null, "CacheRecompiled", "dbo");
        var notes = result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(notes, Has.Some.Contains("dbo.CacheRecompiled is created WITH RECOMPILE"));
            Assert.That(notes, Has.None.Contains("Nothing of it is in the plan cache now"));
        });
    }

    [Test]
    public void Find_AStatementWithOptionRecompile_IsMarked_ForItsFiguresAreOfItsLastRunAlone()
    {
        var result = Find(null, "CacheStatementRecompile", "dbo");
        var statement = result.GetProperty("queries").EnumerateArray().Single();

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("option_recompile").GetBoolean(), Is.True);
            Assert.That(statement.GetProperty("executions").GetInt64(), Is.EqualTo(1), "three runs, as measured on 2019 and 2025");
            Assert.That(statement.GetProperty("plan_generation_num").GetInt64(), Is.GreaterThan(1));
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("option_recompile"));
            Assert.That(Find(Marker).GetProperty("queries")[0].TryGetProperty("option_recompile", out _), Is.False);
        });
    }

    [Test]
    public void Find_LeavesOutAQuerySentFromAnotherDatabase_WhichCountsThere()
    {
        var here = Find(FromMasterMarker);
        var inMaster = Parse(new SchemaReader(_db.ConnectionStringFor("master")).FindCachedQueries(FromMasterMarker, null, null, "duration", 20));

        Assert.Multiple(() =>
        {
            Assert.That(here.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(inMaster.GetProperty("query_count").GetInt32(), Is.EqualTo(1));
            Assert.That(here.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("another"));
        });
    }

    [Test]
    public void Find_WithTopOne_SaysItCutTheList()
    {
        var result = Find(null, orderBy: "executions", top: 1);

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(1));
            Assert.That(result.GetProperty("matched_count").GetInt32(), Is.GreaterThan(1));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.True);
        });
    }

    [TestCase("cpu")]
    [TestCase("logical_reads")]
    [TestCase("physical_reads")]
    [TestCase("avg_duration")]
    [TestCase("recompiles")]
    [TestCase("newest")]
    public void Find_ByEachOrder_FindsTheProcedureStatements(string orderBy) =>
        Assert.That(Find(null, "CacheProc", "dbo", orderBy).GetProperty("query_count").GetInt32(), Is.EqualTo(2));

    [Test]
    public void Find_LeavesOutTheQueriesThisServerSendsToReadTheCache()
    {
        // Every one of these runs the permission check and queries of its own in this database, and caches them here.
        Find(null, "CacheProc", "dbo");
        Find(Marker, orderBy: "newest");
        Owner.GetActiveRequests(50);

        var newest = Find(null, orderBy: "newest", top: 100).GetProperty("queries").EnumerateArray()
            .Select(q => q.GetProperty("statement_text").GetString() ?? "").ToList();

        Assert.Multiple(() =>
        {
            Assert.That(newest, Has.Some.Contains(Marker), "the database's own statements are still there");
            Assert.That(newest, Has.None.Contains("sys.dm_exec_query_stats"));
            Assert.That(newest, Has.None.Contains("sys.dm_exec_requests"));
            Assert.That(newest, Has.None.Contains("HAS_PERMS_BY_NAME"));
        });
    }

    [Test]
    public void Find_ReadsUnderscoreAsAPlainCharacter() =>
        Assert.That(Find("CacheParam_arker").GetProperty("query_count").GetInt32(), Is.EqualTo(0),
            "as a LIKE wildcard, _ would match the M of CacheParamMarker");

    [Test]
    public void Find_ByAnUnknownProcedure_Fails() =>
        Assert.Throws<ToolInputException>(() => Owner.FindCachedQueries(null, "NoSuchProcedure", null, "duration", 20));

    #endregion

    #region get_query_plan_summary from the plan cache

    [Test]
    public void PlanSummary_ByTheOffsetsOfAStatement_IsThatStatementAlone()
    {
        var statement = ProcedureStatement("CacheProcSecond");
        var summary = Summary(statement);
        var source = summary.GetProperty("source");

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(1));
            Assert.That(summary.GetProperty("statements")[0].GetProperty("statement_text").GetString(), Does.Contain("CacheProcSecond"));
            Assert.That(source.GetProperty("kind").GetString(), Is.EqualTo("plan_cache"));
            Assert.That(source.GetProperty("object").GetString(), Is.EqualTo("dbo.CacheProc"));
            Assert.That(source.GetProperty("database").GetString(), Is.EqualTo(TestDatabase.DatabaseName));
            Assert.That(source.GetProperty("statement_start_offset").GetInt32(), Is.EqualTo(statement.GetProperty("statement_start_offset").GetInt32()));
            Assert.That(summary.GetProperty("statements")[0].GetProperty("parameters")[0].GetProperty("compiled_value").GetString(),
                Does.Contain("2025-01-10"));
        });
    }

    [Test]
    public void PlanSummary_OfTheWholePlan_HasEveryStatement_AndGivesOneByItsNumber()
    {
        var statement = ProcedureStatement("CacheProcSecond");
        var whole = Summary(statement, whole: true);
        var second = whole.GetProperty("statements").EnumerateArray()
            .Single(s => s.GetProperty("statement_text").GetString()!.Contains("CacheProcSecond"))
            .GetProperty("statement_number").GetInt32();
        var alone = Summary(statement, whole: true, number: second);

        Assert.Multiple(() =>
        {
            Assert.That(whole.GetProperty("statement_count").GetInt32(), Is.GreaterThanOrEqualTo(2));
            Assert.That(whole.GetProperty("source").TryGetProperty("statement_start_offset", out _), Is.False);
            Assert.That(alone.GetProperty("statements").GetArrayLength(), Is.EqualTo(1));
            Assert.That(alone.GetProperty("statements")[0].GetProperty("statement_text").GetString(), Does.Contain("CacheProcSecond"));
        });
    }

    [Test]
    public void PlanSummary_ByOffsetsThatMatchNoStatement_IsRefused()
    {
        var statement = ProcedureStatement("CacheProcSecond");
        var handle = statement.GetProperty("plan_handle").GetString();
        var start = statement.GetProperty("statement_start_offset").GetInt32();

        var ex = Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(0, handle, start + 2, -1, 0, 40));

        Assert.That(ex!.Message, Does.Contain("no statement of it"));
    }

    [Test]
    public void PlanSummary_OfAPlanThatLeftTheCache_SaysSo_AndPointsBackToTheTools()
    {
        const string evicted = "CacheEvictedMarker";
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Run(conn, $"SELECT COUNT(*) AS {evicted} FROM dbo.CacheProbe WHERE D < @d");
        var handle = Find(evicted).GetProperty("queries")[0].GetProperty("plan_handle").GetString()!;
        Execute(conn, $"DBCC FREEPROCCACHE ({handle}) WITH NO_INFOMSGS;");

        var ex = Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(0, handle, 0, -1, 0, 40));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("is in the plan cache now"));
            Assert.That(ex.Hint, Does.Contain("find_cached_queries"));
        });
    }

    [Test]
    public void PlanSummary_OfAHandleSqlServerRejects_SaysSo()
    {
        var ex = Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(0, "0x06" + string.Concat(Enumerable.Repeat("AB", 63)), 0, -1, 0, 40));

        Assert.That(ex!.Message, Does.Contain("not a valid plan handle"));
    }

    #endregion

    #region Permissions

    [Test]
    public void Reader_WithoutTheServerPermission_IsToldWhichGrantAddsIt()
    {
        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        var handle = Find(Marker).GetProperty("queries")[0].GetProperty("plan_handle").GetString();

        var find = Assert.Throws<ToolInputException>(() => reader.FindCachedQueries(Marker, null, null, "duration", 20));
        var summary = Assert.Throws<ToolInputException>(() => reader.GetQueryPlanSummary(0, handle, 0, -1, 0, 40));
        var area = PlanCacheArea(Parse(reader.CheckPermissions()));

        Assert.Multiple(() =>
        {
            Assert.That(find!.Message, Does.StartWith("Reading the plan cache needs VIEW SERVER"));
            Assert.That(find.Hint, Does.Contain("GRANT VIEW SERVER").And.Contain(TestDatabase.ReaderLogin));
            Assert.That(summary!.Hint, Does.Contain("GRANT VIEW SERVER"));
            Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
            Assert.That(area.GetProperty("grant").GetString(), Does.StartWith("USE master; GRANT VIEW SERVER"));
        });
    }

    [Test]
    public void Reader_WithTheServerPermissionDenied_IsToldNoGrantLiftsIt()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        Execute(master, $"DENY VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            var ex = Assert.Throws<ToolInputException>(() => reader.FindCachedQueries(Marker, null, null, "duration", 20));
            var report = Parse(reader.CheckPermissions());
            var area = PlanCacheArea(report);
            var indexUsage = report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == "index_usage");

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.Contain("denied to [" + TestDatabase.ReaderLogin + "]"));
                Assert.That(ex.Hint, Does.Contain("No GRANT lifts a DENY").And.Not.Contain("GRANT VIEW"));
                Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
                Assert.That(area.GetProperty("missing").GetString(), Does.EndWith("(denied)"));
                Assert.That(area.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                Assert.That(indexUsage.GetProperty("missing").GetString(), Does.EndWith("(denied)"));
                Assert.That(indexUsage.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                Assert.That(report.GetProperty("grant_script").GetString() ?? "", Does.Not.Contain("VIEW SERVER"));
            });
        }
        finally
        {
            // REVOKE takes away the GRANT and the DENY alike.
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
        }
    }

    [Test]
    public void Reader_WithTheServerPermission_FindsTheStatements()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            var query = Parse(reader.FindCachedQueries(Marker, null, null, "duration", 20)).GetProperty("queries")[0];
            var summary = Parse(reader.GetQueryPlanSummary(0, query.GetProperty("plan_handle").GetString(),
                query.GetProperty("statement_start_offset").GetInt32(), query.GetProperty("statement_end_offset").GetInt32(), 0, 40));

            Assert.Multiple(() =>
            {
                Assert.That(query.GetProperty("executions").GetInt64(), Is.EqualTo(3));
                Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(1));
                Assert.That(PlanCacheArea(Parse(reader.CheckPermissions())).GetProperty("status").GetString(), Is.EqualTo("complete"));
            });
        }
        finally
        {
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
        }
    }

    private static JsonElement PlanCacheArea(JsonElement report) =>
        report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == "plan_cache_and_activity");

    #endregion

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
