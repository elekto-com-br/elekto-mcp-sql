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
/// query that runs three times, a procedure of two statements that runs twice, procedures created WITH RECOMPILE,
/// with OPTION (RECOMPILE), that only call another and that never ran, a query sent from master that names this
/// database's table, which belongs to master, and from SQL Server 2022 a procedure whose statement runs as variants;
/// then the logins without the server permission, with it denied, and with it.
/// </summary>
[TestFixture]
public class PlanCacheSchemaReaderTests
{
    /// <summary>A column alias found only in the parameterized query's text, so a text search finds that one alone.</summary>
    private const string Marker = "CacheParamMarker";

    private const string FromMasterMarker = "CacheFromMasterMarker";

    /// <summary>A column alias of a query whose text has OPTION, then a parenthesis, then RECOMPILE, with no such hint.</summary>
    private const string LookAlikeMarker = "CacheLookAlikeMarker";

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

        // A procedure that only calls another has its plan cached with no statement of its own; one never run has none.
        Execute(conn, "CREATE PROCEDURE dbo.CacheInner AS SELECT COUNT(*) AS CacheInnerCount FROM dbo.CacheProbe;");
        Execute(conn, "CREATE PROCEDURE dbo.CacheWrapper AS EXEC dbo.CacheInner;");
        Execute(conn, "CREATE PROCEDURE dbo.CacheNeverRun AS SELECT COUNT(*) AS CacheNeverRunCount FROM dbo.CacheProbe;");
        Execute(conn, "EXEC dbo.CacheWrapper;");

        for (var i = 0; i < 3; i++) Run(conn, $"SELECT COUNT(*) AS {Marker} FROM dbo.CacheProbe WHERE D = @d");
        Execute(conn, "EXEC dbo.CacheProc @d = '2025-01-10';");
        Execute(conn, "EXEC dbo.CacheProc @d = '2025-01-10';");
        Execute(conn, "EXEC dbo.CacheRecompiled @d = '2025-01-10';");

        // The hint in lower case, which a case-sensitive server collation would not match as written in upper case, and
        // a query that names OPTION and RECOMPILE without the hint.
        Execute(conn, """
            CREATE PROCEDURE dbo.CacheLowerRecompile @d DATE AS
            select count(*) as CacheLowerEveryRun from dbo.CacheProbe where D = @d option (recompile);
            """);
        Execute(conn, "EXEC dbo.CacheLowerRecompile @d = '2025-01-10';");
        Run(conn, $"SELECT COUNT(*) AS {LookAlikeMarker}, MAX(V) AS OptionCount FROM dbo.CacheProbe "
                  + "WHERE V IN (SELECT V AS RecompileValue FROM dbo.CacheProbe WHERE D = @d)");

        // A scalar function SQL Server can inline (from SQL Server 2019), and a multi-statement table-valued function,
        // neither of which sys.dm_exec_function_stats counts.
        Execute(conn, "CREATE FUNCTION dbo.CacheInlineFn (@x INT) RETURNS INT AS BEGIN RETURN @x + 1; END;");
        Execute(conn, """
            CREATE FUNCTION dbo.CacheTvf (@d DATE) RETURNS @r TABLE (N INT) AS
            BEGIN
                INSERT @r (N) SELECT COUNT(*) AS CacheTvfCount FROM dbo.CacheProbe WHERE D = @d;
                RETURN;
            END;
            """);
        Run(conn, "SELECT MAX(dbo.CacheInlineFn(V)) AS CacheInlineCaller FROM dbo.CacheProbe WHERE D = @d");
        Run(conn, "SELECT N AS CacheTvfCaller FROM dbo.CacheTvf(@d)");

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
            Assert.That(notes, Has.None.Contains("Nothing of"));
            Assert.That(notes, Has.None.Contains("has its plan in the cache"));
        });
    }

    [Test]
    public void Find_AProcedureThatOnlyCallsAnother_HasItsPlanCached_WithNoStatementOfItsOwn()
    {
        var result = Find(null, "CacheWrapper", "dbo");
        var notes = result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(result.GetProperty("module_stats").EnumerateArray().Single().GetProperty("executions").GetInt64(), Is.EqualTo(1));
            Assert.That(notes, Has.Some.Contains("dbo.CacheWrapper has its plan in the cache, as module_stats shows"));
            Assert.That(notes, Has.None.Contains("Nothing of"));
        });
    }

    [Test]
    public void Find_AProcedureThatNeverRan_SaysNothingOfItIsCached()
    {
        var result = Find(null, "CacheNeverRun", "dbo");

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(result.GetProperty("module_stats").GetArrayLength(), Is.EqualTo(0));
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("Nothing of dbo.CacheNeverRun is in the plan cache now"));
        });
    }

    /// <remarks>
    /// From SQL Server 2022, at compatibility level 160, a statement filtering on a skewed column can run as variants,
    /// each cached as a prepared statement of its own whose text names the procedure only in its PLAN PER VALUE hint,
    /// while the procedure's plan keeps the dispatcher alone. SQL Server 2025 made variants of this one with 120,000 rows,
    /// and none with 60,000.
    /// </remarks>
    [Test]
    public void Find_ByProcedure_ListsTheVariantsOfAParameterSensitiveStatement()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using (var level = conn.CreateCommand())
        {
            level.CommandText = "SELECT compatibility_level FROM sys.databases WHERE name = DB_NAME();";
            if (Convert.ToInt32(level.ExecuteScalar()) < 160)
                Assert.Ignore("Parameter sensitive plan optimization came with SQL Server 2022, at compatibility level 160.");
        }

        Execute(conn, "CREATE TABLE dbo.CacheSkewed (Id INT IDENTITY NOT NULL CONSTRAINT PK_CacheSkewed PRIMARY KEY, K INT NOT NULL, V INT NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.CacheSkewed (K, V)
            SELECT CASE WHEN n <= 119900 THEN 1 ELSE n END, n % 7
            FROM (SELECT TOP (120000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) numbers;
            """);
        Execute(conn, "CREATE INDEX IX_CacheSkewed_K ON dbo.CacheSkewed (K);");
        Execute(conn, "CREATE PROCEDURE dbo.CacheSensitive @k INT AS SELECT COUNT(*) AS CacheSensitiveCount, MAX(V) AS CacheSensitiveMax FROM dbo.CacheSkewed WHERE K = @k;");
        foreach (var k in new[] { 1, 120000, 1 }) Execute(conn, $"EXEC dbo.CacheSensitive @k = {k};");

        // Asked from master, so that the question is not cached among this database's statements.
        using (var master = new SqlConnection(_db.ConnectionStringFor("master")))
        using (var variants = master.CreateCommand())
        {
            master.Open();
            variants.CommandText = $"""
                SELECT COUNT(*)
                FROM sys.dm_exec_query_stats qs CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
                WHERE st.text LIKE N'%PLAN PER VALUE(ObjectID = '
                                   + CONVERT(nvarchar(11), OBJECT_ID(N'[{TestDatabase.DatabaseName}].dbo.CacheSensitive')) + N',%';
                """;
            if ((int)variants.ExecuteScalar()! == 0)
                Assert.Ignore("SQL Server kept no variant of the statement; parameter sensitive plan optimization may be off here.");
        }

        var result = Find(null, "CacheSensitive", "dbo");
        var statements = result.GetProperty("queries").EnumerateArray().ToList();
        var module = result.GetProperty("module_stats").EnumerateArray().Single();
        var dispatcher = Parse(Owner.GetQueryPlanSummary(0, module.GetProperty("plan_handle").GetString(), 0, -1, 0, 40));

        Assert.Multiple(() =>
        {
            Assert.That(statements, Is.Not.Empty);
            Assert.That(statements.Select(s => s.GetProperty("object").GetString()).Distinct(), Is.EqualTo(new[] { "dbo.CacheSensitive" }));
            Assert.That(statements.All(s => s.TryGetProperty("query_variant_id", out _)), Is.True);
            Assert.That(statements.Sum(s => s.GetProperty("executions").GetInt64()), Is.EqualTo(3), "the variants share the runs");
            Assert.That(module.GetProperty("executions").GetInt64(), Is.EqualTo(3));
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("A statement with query_variant_id is a variant"));
            Assert.That(dispatcher.GetProperty("statements")[0].GetProperty("statement_type").GetString(), Is.EqualTo("MULTIPLE PLAN"));
            Assert.That(dispatcher.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("is a dispatcher"));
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

        // The permission check is told by a fragment of its own: check_permissions, which the Reader_ tests call, sends
        // other checks that this tool lists, as it lists any other tool's queries.
        Assert.Multiple(() =>
        {
            Assert.That(newest, Has.Some.Contains(Marker), "the database's own statements are still there");
            Assert.That(newest, Has.None.Contains("sys.dm_exec_query_stats"));
            Assert.That(newest, Has.None.Contains("sys.dm_exec_requests"));
            Assert.That(newest, Has.None.Contains("'DATABASE', 'SELECT'"));
        });
    }

    /// <remarks>
    /// Under PARAMETERIZATION FORCED, SQL Server caches each statement of a plain batch as a parameterized statement of
    /// its own, whose text drops the marker comment; it leaves alone a batch the client parameterized, as the tools send
    /// theirs.
    /// </remarks>
    [Test]
    public void Find_InADatabaseWithForcedParameterization_StillLeavesOutTheQueriesThisServerSends()
    {
        const string database = TestDatabase.DatabaseName + "_Forced";
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        DropDatabaseIfExists(master, database);
        Execute(master, $"CREATE DATABASE [{database}];");
        try
        {
            Execute(master, $"ALTER DATABASE [{database}] SET PARAMETERIZATION FORCED;");
            var reader = new SchemaReader(_db.ConnectionStringFor(database));
            reader.FindCachedQueries(null, null, null, "newest", 20);
            reader.GetActiveRequests(50);

            var newest = Parse(reader.FindCachedQueries(null, null, null, "newest", 100)).GetProperty("queries").EnumerateArray()
                .Select(q => q.GetProperty("statement_text").GetString() ?? "").ToList();

            Assert.Multiple(() =>
            {
                Assert.That(newest, Has.None.Contains("all_columns"), "find_cached_queries' check of the spill columns");
                Assert.That(newest, Has.None.Contains("server_permissions"), "the check of the server permission");
                Assert.That(newest, Has.None.Contains("dm_exec_requests"), "get_active_requests' own queries");
            });
        }
        finally
        {
            DropDatabaseIfExists(master, database);
        }
    }

    [Test]
    public void Find_ByProcedureAndATextNoneOfItsStatementsHas_SaysNothingOfStatementsWithoutFigures()
    {
        var result = Find("NoSuchFragmentAnywhere", "CacheProc", "dbo");
        var notes = result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("query_count").GetInt32(), Is.EqualTo(0));
            Assert.That(result.GetProperty("module_stats").GetArrayLength(), Is.EqualTo(1));
            Assert.That(notes, Has.None.Contains("no statement with figures"));
            Assert.That(notes, Has.None.Contains("Nothing of"));
        });
    }

    [Test]
    public void Find_AStatementWithTheHintInLowerCase_IsMarked() =>
        Assert.That(Find(null, "CacheLowerRecompile", "dbo").GetProperty("queries").EnumerateArray().Single()
            .GetProperty("option_recompile").GetBoolean(), Is.True);

    [Test]
    public void Find_AStatementThatOnlyNamesOptionAndRecompile_IsNotMarked() =>
        Assert.That(Find(LookAlikeMarker).GetProperty("queries")[0].TryGetProperty("option_recompile", out _), Is.False,
            "OptionCount ... IN (SELECT V AS RecompileValue ...) is no OPTION (RECOMPILE)");

    [Test]
    public void Find_AScalarFunctionSqlServerInlines_IsNotSaidNotToHaveRun()
    {
        using (var conn = new SqlConnection(_db.ConnectionString))
        using (var level = conn.CreateCommand())
        {
            conn.Open();
            level.CommandText =
                "SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), compatibility_level FROM sys.databases WHERE name = DB_NAME();";
            using var read = level.ExecuteReader();
            read.Read();
            if (read.GetInt32(0) < 15 || Convert.ToInt32(read.GetValue(1)) < 150)
                Assert.Ignore("Scalar UDF inlining came with SQL Server 2019, at compatibility level 150.");
        }

        var notes = Find(null, "CacheInlineFn", "dbo").GetProperty("notes").EnumerateArray().Select(n => n.GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(notes, Has.Some.Contains("dbo.CacheInlineFn is a scalar function SQL Server can inline"));
            Assert.That(notes, Has.None.Contains("Nothing of"));
        });
    }

    [Test]
    public void Find_AMultiStatementTableValuedFunction_ListsItsStatements_AndSaysItKeepsNoTotals()
    {
        var result = Find(null, "CacheTvf", "dbo");

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("statement_text").GetString()),
                Has.Some.Contains("CacheTvfCount"));
            Assert.That(result.GetProperty("module_stats").GetArrayLength(), Is.EqualTo(0));
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()),
                Has.Some.Contains("dbo.CacheTvf is a multi-statement table-valued function"));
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
        var end = statement.GetProperty("statement_end_offset").GetInt32();

        var ex = Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(0, handle, start + 2, end, 0, 40));

        Assert.That(ex!.Message, Does.Contain("no statement of it"));
    }

    /// <remarks>
    /// The plan cache gives every statement, the last one too, the offset where it ends, and sys.dm_exec_text_query_plan
    /// picks one by both offsets: with -1 as its end, even the last statement comes back with no plan.
    /// </remarks>
    [Test]
    public void PlanSummary_OfTheLastStatement_HasItsOwnEndOffset_NotMinusOne()
    {
        var statement = ProcedureStatement("CacheProcSecond");

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("statement_end_offset").GetInt32(), Is.Not.EqualTo(-1));
            Assert.Throws<ToolInputException>(() => Owner.GetQueryPlanSummary(0, statement.GetProperty("plan_handle").GetString(),
                statement.GetProperty("statement_start_offset").GetInt32(), -1, 0, 40));
        });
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
            var queryStore = report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == "query_store");

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.Contain("denied to [" + TestDatabase.ReaderLogin + "]"));
                Assert.That(ex.Hint, Does.Contain("No GRANT lifts a DENY").And.Not.Contain("GRANT VIEW"));
                Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
                Assert.That(area.GetProperty("missing").GetString(), Does.EndWith("(denied)"));
                Assert.That(area.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                Assert.That(indexUsage.GetProperty("missing").GetString(), Does.EndWith("(denied)"));
                Assert.That(indexUsage.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                // The server DENY refuses the database permission too, whatever is granted in the database.
                Assert.That(queryStore.GetProperty("missing").GetString(), Does.EndWith("(denied on the server)"));
                Assert.That(queryStore.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                Assert.That(report.GetProperty("grant_script").GetString() ?? "",
                    Does.Not.Contain("VIEW SERVER").And.Not.Contain("VIEW DATABASE"));
            });
        }
        finally
        {
            // REVOKE takes away the GRANT and the DENY alike.
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
        }
    }

    /// <remarks>ALTER SERVER STATE covers VIEW SERVER STATE, so a DENY of it refuses the DMVs to a login granted that.</remarks>
    [Test]
    public void Reader_WithAlterServerStateDenied_IsToldOfTheDeny_NotOfAGrant()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            Execute(master, $"DENY ALTER SERVER STATE TO [{TestDatabase.ReaderLogin}];");
            var ex = Assert.Throws<ToolInputException>(() => reader.FindCachedQueries(Marker, null, null, "duration", 20));

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.Contain("denied to [" + TestDatabase.ReaderLogin + "]"));
                Assert.That(ex.Hint, Does.Contain("No GRANT lifts a DENY").And.Not.Contain("GRANT VIEW"));
            });
        }
        finally
        {
            Execute(master, $"REVOKE ALTER SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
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
            var area = PlanCacheArea(Parse(reader.CheckPermissions()));

            // The reader lacks VIEW DEFINITION, so the tools work but cannot name the modules it holds no permission on.
            Assert.Multiple(() =>
            {
                Assert.That(query.GetProperty("executions").GetInt64(), Is.EqualTo(3));
                Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(1));
                Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("partial"));
                Assert.That(area.GetProperty("missing").GetString(), Is.EqualTo("VIEW DEFINITION on the database"));
                Assert.That(area.GetProperty("grant").GetString(), Does.StartWith("GRANT VIEW DEFINITION"));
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

    private static void DropDatabaseIfExists(SqlConnection master, string database) =>
        Execute(master, $"""
            IF DB_ID('{database}') IS NOT NULL
            BEGIN
                ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                DROP DATABASE [{database}];
            END
            """);
}
