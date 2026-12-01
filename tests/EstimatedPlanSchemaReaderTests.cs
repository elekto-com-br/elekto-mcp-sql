// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data;
using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// get_estimated_plan against a real server: procedures with defaults, OUTPUT and table-valued parameters,
/// temporary tables made either way, a procedure longer than the summary keeps, one that calls another, and
/// one that deletes, which must delete nothing; queries; and the logins that lack SHOWPLAN, have it denied, or
/// lack EXECUTE.
/// </summary>
[TestFixture]
public class EstimatedPlanSchemaReaderTests
{
    /// <summary>Statements in dbo.LongProc besides its SET NOCOUNT ON: more than the summary shows in full.</summary>
    private const int LongProcSelects = ShowplanSummary.MaxStatements + 5;

    private static TestDatabase _db = null!;

    private static SchemaReader Owner => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, """
            CREATE TABLE dbo.Quote (
                QuoteId       INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_Quote PRIMARY KEY,
                ReferenceDate DATE          NOT NULL,
                SecurityId    INT           NOT NULL,
                Book          INT           NOT NULL,
                Price         DECIMAL(18,6) NOT NULL
            );
            """);
        Execute(conn, """
            INSERT INTO dbo.Quote (ReferenceDate, SecurityId, Book, Price)
            SELECT DATEADD(DAY, n % 100, '2025-01-01'), n % 50, n % 7, n * 0.01
            FROM (SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
                  FROM sys.all_objects a CROSS JOIN sys.all_objects b) numbers;
            """);
        Execute(conn, "CREATE INDEX IX_Quote_ReferenceDate ON dbo.Quote (ReferenceDate) INCLUDE (SecurityId, Price);");
        Execute(conn, "CREATE TYPE dbo.SecurityIds AS TABLE (SecurityId INT PRIMARY KEY);");

        Execute(conn, """
            CREATE PROCEDURE dbo.QuoteTotals @d DATE, @book INT = 3 AS
            SET NOCOUNT ON;
            SELECT SecurityId, SUM(Price) AS Total FROM dbo.Quote WHERE ReferenceDate >= @d AND Book = @book GROUP BY SecurityId;
            """);
        Execute(conn, """
            CREATE PROCEDURE financeiro.QuoteTotals @d DATE AS
            SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = @d;
            """);
        Execute(conn, "CREATE PROCEDURE dbo.QuoteCount @d DATE, @book INT AS SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = @d AND Book = @book;");
        Execute(conn, "CREATE PROCEDURE dbo.QuoteCountOut @d DATE, @n INT OUTPUT AS SELECT @n = COUNT(*) FROM dbo.Quote WHERE ReferenceDate = @d;");
        Execute(conn, """
            CREATE PROCEDURE dbo.QuotesOf @ids dbo.SecurityIds READONLY, @d DATE AS
            SELECT q.QuoteId, q.Price FROM dbo.Quote q JOIN @ids i ON i.SecurityId = q.SecurityId WHERE q.ReferenceDate = @d;
            """);
        Execute(conn, """
            CREATE PROCEDURE dbo.WithCreatedTable @d DATE AS
            SET NOCOUNT ON;
            CREATE TABLE #totals (SecurityId INT PRIMARY KEY, Total DECIMAL(18,6));
            INSERT INTO #totals SELECT SecurityId, SUM(Price) FROM dbo.Quote WHERE ReferenceDate = @d GROUP BY SecurityId;
            SELECT t.SecurityId, t.Total FROM #totals t WHERE t.Total > 0;
            DROP TABLE #totals;
            """);
        Execute(conn, """
            CREATE PROCEDURE dbo.WithSelectInto @d DATE AS
            SELECT SecurityId, SUM(Price) AS Total INTO #totals FROM dbo.Quote WHERE ReferenceDate = @d GROUP BY SecurityId;
            SELECT COUNT(*) FROM #totals;
            """);
        Execute(conn, "CREATE PROCEDURE dbo.InnerCount @d DATE AS SELECT COUNT(*) AS InnerTotal FROM dbo.Quote WHERE ReferenceDate = @d;");
        Execute(conn, """
            CREATE PROCEDURE dbo.OuterCount @d DATE AS
            EXEC dbo.InnerCount @d;
            SELECT COUNT(*) AS OuterTotal FROM dbo.Quote WHERE ReferenceDate > @d;
            """);
        Execute(conn, "CREATE PROCEDURE dbo.DeleteDay @d DATE AS DELETE FROM dbo.Quote WHERE ReferenceDate = @d;");
        Execute(conn, "CREATE PROCEDURE dbo.QuoteByHash @h VARBINARY(16) AS SELECT COUNT(*) FROM dbo.Quote WHERE CAST(QuoteId AS VARBINARY(16)) = @h;");
        Execute(conn, "CREATE PROCEDURE dbo.QuoteCached @d DATE AS SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = @d;");
        Execute(conn, "CREATE PROCEDURE dbo.QuoteWithStamp @id INT, @stamp TIMESTAMP AS SELECT COUNT(*) FROM dbo.Quote WHERE QuoteId = @id;");
        Execute(conn, "CREATE PROCEDURE dbo.QuoteByCode @code VARCHAR(10) AS SELECT COUNT(*) FROM dbo.Quote WHERE CAST(SecurityId AS VARCHAR(10)) = @code;");
        Execute(conn, $"""
            DECLARE @sql nvarchar(max) = N'CREATE PROCEDURE dbo.LongProc @d DATE AS SET NOCOUNT ON;' + CHAR(10);
            DECLARE @i int = 1;
            WHILE @i <= {LongProcSelects}
            BEGIN
                SET @sql += CONCAT(N'SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = DATEADD(DAY, ', @i, N', @d);', CHAR(10));
                SET @i += 1;
            END;
            EXEC (@sql);
            """);

        // The narrow login reads dbo.Quote only through this procedure, as an application role would.
        Execute(conn, "CREATE PROCEDURE dbo.QuoteCountForApp @d DATE AS SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = @d;");
        if (_db.RestrictedLoginsUnavailable is null)
            Execute(conn, $"GRANT EXECUTE ON dbo.QuoteCountForApp TO [{TestDatabase.NarrowLogin}];");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Plan(string procedure, string? parameters, int statement = 0, string? schema = null) =>
        Parse(Owner.GetEstimatedPlan(procedure, schema, parameters, null, statement, 40));

    private static JsonElement Query(string query) => Parse(Owner.GetEstimatedPlan(null, null, null, query, 0, 40));

    private static JsonElement StatementOfType(JsonElement plan, string type) =>
        plan.GetProperty("statements").EnumerateArray().First(s => s.GetProperty("statement_type").GetString() == type);

    private static Dictionary<string, string?> CompiledValues(JsonElement statement) =>
        statement.GetProperty("parameters").EnumerateArray().ToDictionary(
            p => p.GetProperty("name").GetString()!, p => p.GetProperty("compiled_value").GetString());

    private static JsonElement Passed(JsonElement plan, string name) =>
        plan.GetProperty("source").GetProperty("parameters").EnumerateArray().Single(p => p.GetProperty("name").GetString() == name);

    #region Procedures

    [Test]
    public void Procedure_IsCompiledForTheValuesGiven_AndForTheDefaultsOfTheOnesLeftOut()
    {
        var plan = Plan("QuoteTotals", "@d = '2025-03-01'", schema: "dbo");
        var values = CompiledValues(StatementOfType(plan, "SELECT"));

        Assert.Multiple(() =>
        {
            Assert.That(plan.GetProperty("source").GetProperty("mode").GetString(), Is.EqualTo("procedure"));
            Assert.That(plan.GetProperty("source").GetProperty("procedure").GetString(), Is.EqualTo("dbo.QuoteTotals"));
            Assert.That(values["@d"], Is.EqualTo("'2025-03-01'"));
            Assert.That(values["@book"], Is.EqualTo("(3)"), "the procedure's default");
            Assert.That(Passed(plan, "@d").GetProperty("passed").GetString(), Is.EqualTo("value"));
            Assert.That(Passed(plan, "@book").GetProperty("passed").GetString(), Is.EqualTo("default"));
            Assert.That(plan.GetProperty("source").GetProperty("note").GetString(), Does.Contain("nothing ran"));
        });
    }

    [Test]
    public void Procedure_GivenValuesInOrder_IsCompiledForThem()
    {
        var values = CompiledValues(StatementOfType(Plan("QuoteTotals", "'2025-03-01', 2", schema: "dbo"), "SELECT"));

        Assert.That(values["@book"], Is.EqualTo("(2)"));
    }

    [Test]
    public void Procedure_ThatDeletes_DeletesNothing()
    {
        var before = Count("SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = '2025-03-01';");

        var plan = Plan("DeleteDay", "@d = '2025-03-01'");

        Assert.Multiple(() =>
        {
            Assert.That(StatementOfType(plan, "DELETE").GetProperty("has_plan").GetBoolean(), Is.True);
            Assert.That(before, Is.GreaterThan(0));
            Assert.That(Count("SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = '2025-03-01';"), Is.EqualTo(before));
        });
    }

    [Test]
    public void Procedure_WithoutAValueForAParameterThatHasNoDefault_SaysWhichOne()
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteCount", "@d = '2025-03-01'"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("@book").And.Contain("without a default"));
            Assert.That(ex.Hint, Does.Contain("@d date, @book int"));
        });
    }

    [Test]
    public void Procedure_OutputParameterLeftOut_IsPassedAsNull()
    {
        var plan = Plan("QuoteCountOut", "@d = '2025-03-01'");

        Assert.Multiple(() =>
        {
            Assert.That(Passed(plan, "@n").GetProperty("passed").GetString(), Is.EqualTo("NULL (OUTPUT, not given)"));
            Assert.That(CompiledValues(plan.GetProperty("statements")[0])["@n"], Is.EqualTo("NULL"));
        });
    }

    [Test]
    public void Procedure_TableValuedParameter_CompilesEmpty_AndCannotBeGivenAValue()
    {
        var plan = Plan("QuotesOf", "@d = '2025-03-01'");
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuotesOf", "@ids = NULL, @d = '2025-03-01'"));

        Assert.Multiple(() =>
        {
            Assert.That(Passed(plan, "@ids").GetProperty("passed").GetString(), Is.EqualTo("empty table"));
            Assert.That(Passed(plan, "@ids").GetProperty("type").GetString(), Is.EqualTo("dbo.SecurityIds"));
            Assert.That(ex!.Message, Does.Contain("table-valued"));
        });
    }

    [TestCase("@d = '2025-03-01 10:30'", "changes when converted", TestName = "Procedure_ValueTheConversionWouldChange_IsRefused")]
    [TestCase("@d = '2025-13-45'", "cannot be converted", TestName = "Procedure_ValueThatIsNotADate_IsRefused")]
    [TestCase("@d = '2025-03-01', @book = 1.5", "cannot be converted to int", TestName = "Procedure_DecimalForAnInteger_IsRefused")]
    [TestCase("@d = '', @book = 1", "is blank", TestName = "Procedure_BlankDate_IsRefused")]
    [TestCase("@d = '2025-03-01', @nope = 1", "has no parameter @nope", TestName = "Procedure_UnknownParameter_IsRefused")]
    [TestCase("@d = '2025-03-01', @D = '2025-03-02'", "more than once", TestName = "Procedure_SameParameterTwice_IsRefused")]
    [TestCase("'2025-03-01', 2, 3", "values in order", TestName = "Procedure_MoreValuesThanParameters_AreRefused")]
    public void Procedure_BadValue_IsRefusedBeforeCompiling(string parameters, string message)
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteTotals", parameters, schema: "dbo"));

        Assert.That(ex!.Message, Does.Contain(message));
    }

    [Test]
    public void Procedure_TemporaryTableItCreates_IsEstimatedEmpty_AndSaysSo()
    {
        var plan = Plan("WithCreatedTable", "@d = '2025-03-01'");
        var reading = plan.GetProperty("statements").EnumerateArray()
            .Single(s => s.GetProperty("statement_type").GetString() == "SELECT");

        Assert.Multiple(() =>
        {
            Assert.That(reading.GetProperty("temporary_tables").EnumerateArray().Select(t => t.GetString()), Is.EqualTo(new[] { "#totals" }));
            Assert.That(plan.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("as if the table were empty"));
        });
    }

    [Test]
    public void Procedure_TemporaryTableFilledBySelectInto_FailsAsAWhole_AndPointsToQuery()
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("WithSelectInto", "@d = '2025-03-01'"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("#totals").And.Contain("without running it"));
            Assert.That(ex.Hint, Does.Contain("'query'").And.Contain("leave INTO out"));
        });
    }

    [Test]
    public void Procedure_LongerThanTheSummaryKeeps_ShowsTheCostliest_AndOneByNumber()
    {
        var plan = Plan("LongProc", "@d = '2025-03-01'");
        var count = LongProcSelects + 1;
        var last = Plan("LongProc", "@d = '2025-03-01'", statement: count);

        Assert.Multiple(() =>
        {
            Assert.That(plan.GetProperty("statement_count").GetInt32(), Is.EqualTo(count));
            Assert.That(plan.GetProperty("statements_shown").GetInt32(), Is.EqualTo(ShowplanSummary.MaxStatements));
            Assert.That(plan.GetProperty("statements_truncated").GetBoolean(), Is.True);
            Assert.That(plan.GetProperty("statement_index").GetArrayLength(), Is.EqualTo(count));
            Assert.That(plan.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("'statement'"));
            Assert.That(last.GetProperty("statements").GetArrayLength(), Is.EqualTo(1));
            Assert.That(last.GetProperty("statements")[0].GetProperty("statement_number").GetInt32(), Is.EqualTo(count));
            Assert.That(last.GetProperty("statements")[0].GetProperty("statement_text").GetString(), Does.Contain($"DATEADD(DAY, {LongProcSelects}, @d)"));
        });
    }

    [Test]
    public void Procedure_CallingAnother_MarksTheStatementsOfTheOneItCalls()
    {
        var plan = Plan("OuterCount", "@d = '2025-03-01'");
        var statements = plan.GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements.Count(s => s.TryGetProperty("called_procedure", out var p) && p.GetString() == "dbo.InnerCount"), Is.EqualTo(1));
            Assert.That(plan.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("called_procedure"));
        });
    }

    [Test]
    public void Procedure_BinaryValueWithTrailingSpaces_IsPassedAsItsBytes()
    {
        var plan = Plan("QuoteByHash", "@h = '0x01 '");

        Assert.Multiple(() =>
        {
            Assert.That(Passed(plan, "@h").GetProperty("value").GetString(), Is.EqualTo("0x01"));
            Assert.That(CompiledValues(plan.GetProperty("statements")[0])["@h"], Is.EqualTo("0x01"));
        });
    }

    [Test]
    public void Procedure_BinaryWithAnOddNumberOfDigits_IsPassedAsSqlServerReadsIt() =>
        Assert.That(Passed(Plan("QuoteByHash", "@h = 0xABC"), "@h").GetProperty("value").GetString(), Is.EqualTo("0x0ABC"));

    /// <remarks>SQL Server reads 007, unquoted, as the number 7, so an EXEC would pass '7'.</remarks>
    [TestCase("007", TestName = "Procedure_TextParameterGivenAnUnquotedNumber_IsRefused")]
    [TestCase("0x41", TestName = "Procedure_TextParameterGivenUnquotedBinary_IsRefused")]
    public void Procedure_TextParameterGivenAnUnquotedValue_IsRefused_AndToldToQuoteIt(string value)
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteByCode", $"@code = {value}"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("without quotes"));
            Assert.That(ex.Hint, Does.StartWith($"Put text in quotes, as in @code = '{value}'."));
        });
    }

    [Test]
    public void Procedure_TextParameterGivenAQuotedValue_IsCompiledForItAsWritten() =>
        Assert.That(CompiledValues(Plan("QuoteByCode", "@code = '007'").GetProperty("statements")[0])["@code"],
            Is.EqualTo("'007'"));

    [Test]
    public void Procedure_BinaryValueThatDoesNotConvert_IsToldHowToWriteOneForAParameter()
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteByHash", "@h = 'AB01'"));

        Assert.That(ex!.Hint, Does.Contain("0x prefix").And.Not.Contain("histogram"));
    }

    /// <remarks>
    /// Under SHOWPLAN, SQL Server answers a procedure that has a plan in the plan cache with that plan, compiled
    /// for the values of the run that cached it.
    /// </remarks>
    [Test]
    public void Procedure_WithAPlanInTheCache_SaysThePlanCameFromIt()
    {
        using (var conn = new SqlConnection(_db.ConnectionString))
        {
            conn.Open();
            using var run = new SqlCommand("dbo.QuoteCached", conn) { CommandType = CommandType.StoredProcedure };
            run.Parameters.Add(new SqlParameter("@d", SqlDbType.Date) { Value = new DateTime(2025, 1, 5) });
            run.ExecuteScalar();
        }

        var plan = Plan("QuoteCached", "@d = '2025-03-01'");

        Assert.Multiple(() =>
        {
            Assert.That(plan.GetProperty("plan_from_cache").GetBoolean(), Is.True);
            Assert.That(CompiledValues(plan.GetProperty("statements")[0])["@d"], Is.EqualTo("'2025-01-05'"));
            Assert.That(plan.GetProperty("source").GetProperty("note").GetString(), Does.Contain("plan cache"));
            Assert.That(plan.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.StartsWith("plan_from_cache"));
        });
    }

    [Test]
    public void Procedure_CompiledAfresh_SaysNothingOfTheCache() =>
        Assert.That(Plan("QuoteTotals", "@d = '2025-03-01'", schema: "dbo").TryGetProperty("plan_from_cache", out _), Is.False);

    [Test]
    public void Procedure_ThatNeedsAValueOfATypeNothingCanBeGiven_PointsToQuery()
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteWithStamp", "@id = 1"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("@stamp").And.Contain("neither a value nor NULL"));
            Assert.That(ex.Hint, Does.Contain("'query'"));
        });
    }

    [Test]
    public void Procedure_InTwoSchemas_NeedsTheSchema()
    {
        var ex = Assert.Throws<ToolInputException>(() => Plan("QuoteTotals", "@d = '2025-03-01'"));

        Assert.That(ex!.Message, Does.Contain("dbo").And.Contain("financeiro"));
    }

    [Test]
    public void Procedure_ThatDoesNotExist_IsRefused() =>
        Assert.That(Assert.Throws<ToolInputException>(() => Plan("NoSuchProcedure", null))!.Message,
            Does.StartWith("No stored procedure named 'NoSuchProcedure'"));

    #endregion

    #region Queries

    [Test]
    public void Query_IsCompiledWithItsLiterals()
    {
        var plan = Query("SELECT SecurityId, SUM(Price) FROM dbo.Quote WHERE ReferenceDate = '2025-03-01' GROUP BY SecurityId");
        var statement = plan.GetProperty("statements")[0];

        Assert.Multiple(() =>
        {
            Assert.That(plan.GetProperty("source").GetProperty("mode").GetString(), Is.EqualTo("query"));
            Assert.That(statement.GetProperty("operators").EnumerateArray().Select(o => o.GetProperty("physical_op").GetString()),
                Does.Contain("Index Seek"));
        });
    }

    [Test]
    public void Query_WithATableHint_IsCompiledWithIt()
    {
        var statement = Query("SELECT COUNT(*) FROM dbo.Quote WITH (INDEX(PK_Quote)) WHERE ReferenceDate = '2025-03-01'")
            .GetProperty("statements")[0];

        var objects = statement.GetProperty("operators").EnumerateArray()
            .Where(o => o.TryGetProperty("object", out _))
            .Select(o => o.GetProperty("object").GetString());

        Assert.That(objects, Has.Some.Contains("PK_Quote"));
    }

    [Test]
    public void Query_ThatNamesARefusedFunctionUnderAnotherSpelling_IsRefusedOnTheConnection()
    {
        var ex = Assert.Throws<ToolInputException>(() => Query("SELECT * FROM sys.[dm_os_file_exists ](N'C:/x')"));

        Assert.That(ex!.Message, Does.StartWith("'query' names").And.Contain("sys.dm_os_file_exists"));
    }

    [Test]
    public void Query_WithAMistake_FailsWithWhatSqlServerSaid()
    {
        var ex = Assert.Throws<ToolInputException>(() => Query("SELECT NoSuchColumn FROM dbo.Quote"));

        Assert.That(ex!.Message, Does.StartWith("SQL Server could not compile the query (error 207)"));
    }

    /// <remarks>Another session holds the table, filled, as a global temporary table is meant to be shared.</remarks>
    [Test]
    public void Query_OnAGlobalTemporaryTable_IsCompiledForTheRowsItHolds()
    {
        using var holder = new SqlConnection(new SqlConnectionStringBuilder(_db.ConnectionString) { Pooling = false }.ConnectionString);
        holder.Open();
        Execute(holder, """
            CREATE TABLE ##EstimatedPlanGlobal (v INT);
            INSERT INTO ##EstimatedPlanGlobal SELECT TOP (5000) 1 FROM sys.all_objects a CROSS JOIN sys.all_objects b;
            """);

        var statement = Query("SELECT COUNT(*) FROM ##EstimatedPlanGlobal").GetProperty("statements")[0];

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("has_plan").GetBoolean(), Is.True);
            Assert.That(statement.TryGetProperty("temporary_tables", out _), Is.False);
            Assert.That(statement.GetProperty("operators").EnumerateArray()
                .Select(o => o.TryGetProperty("est_rows", out var rows) ? rows.GetDouble() : 0), Has.Some.EqualTo(5000));
        });
    }

    [Test]
    public void Query_NamingADatabaseThatDoesNotExist_FailsAsTheCompilationSaysIt()
    {
        var ex = Assert.Throws<ToolInputException>(() => Query("SELECT COUNT(*) FROM NoSuchDatabaseHere.dbo.Quote"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("SQL Server could not compile the query"));
            Assert.That(ex.Message, Does.Not.Contain("all_objects"));
        });
    }

    [Test]
    public void Query_AskedForAStatementPastTheLast_StillNamesTheStatisticsItsCompilationMade()
    {
        using (var conn = new SqlConnection(_db.ConnectionString))
        {
            conn.Open();
            Execute(conn, """
                CREATE TABLE dbo.Fresher (FresherId INT IDENTITY CONSTRAINT PK_Fresher PRIMARY KEY, Val INT NOT NULL);
                INSERT INTO dbo.Fresher (Val) SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects a CROSS JOIN sys.all_objects b;
                """);
        }

        var ex = Assert.Throws<ToolInputException>(() =>
            Owner.GetEstimatedPlan(null, null, null, "SELECT COUNT(*) FROM dbo.Fresher WHERE Val > 4000", 2, 40));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'statement' is 2"));
            Assert.That(ex.Hint, Does.Contain("[dbo].[Fresher].[_WA_Sys_"));
        });
    }

    [Test]
    public void Query_ThatMakesSqlServerCreateAStatistic_NamesIt()
    {
        using (var conn = new SqlConnection(_db.ConnectionString))
        {
            conn.Open();
            Execute(conn, """
                CREATE TABLE dbo.Fresh (FreshId INT IDENTITY CONSTRAINT PK_Fresh PRIMARY KEY, Val INT NOT NULL);
                INSERT INTO dbo.Fresh (Val) SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects a CROSS JOIN sys.all_objects b;
                """);
        }

        var plan = Query("SELECT COUNT(*) FROM dbo.Fresh WHERE Val > 4000");

        Assert.Multiple(() =>
        {
            Assert.That(plan.GetProperty("statistics_options").GetProperty("auto_create").GetBoolean(), Is.True);
            Assert.That(plan.GetProperty("statistics_changed_by_compile").EnumerateArray().Select(s => s.GetString()),
                Has.Some.StartsWith("[dbo].[Fresh].[_WA_Sys_"));
        });
    }

    #endregion

    #region SHOWPLAN on and off

    [Test]
    public void Check_WithoutShowplanOn_RefusesToGoOn()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();

        Assert.Throws<InvalidOperationException>(() => Owner.RequireShowplanOn(conn));
    }

    [Test]
    public void EndShowplan_LeavesAConnectionThatRunsQueriesAgain()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, "SET SHOWPLAN_XML ON;");
        Assert.DoesNotThrow(() => Owner.RequireShowplanOn(conn));

        Owner.EndShowplan(conn);

        Assert.That(Scalar(conn, "SELECT 1;"), Is.EqualTo(1));
    }

    /// <remarks>
    /// The pool resets a connection it hands out again, so only the connection the reader used, looked at before
    /// that, shows what it left behind.
    /// </remarks>
    [Test]
    public void CompileUnderShowplan_LeavesItsConnectionAsItFoundIt_AfterACompileAndAFailure()
    {
        using var conn = new SqlConnection(new SqlConnectionStringBuilder(_db.ConnectionString) { Pooling = false }.ConnectionString);
        conn.Open();
        var reader = Owner;

        var plans = reader.CompileUnderShowplan(conn, () => NewCommand(conn, "SELECT COUNT(*) FROM dbo.Quote;"));
        var afterCompile = new[] { Scalar(conn, "SELECT 1;"), Scalar(conn, "SELECT @@TRANCOUNT;") };
        Assert.Throws<SqlException>(() => reader.CompileUnderShowplan(conn, () => NewCommand(conn, "SELECT NoSuchColumn FROM dbo.Quote;")));
        var afterFailure = new[] { Scalar(conn, "SELECT 1;"), Scalar(conn, "SELECT @@TRANCOUNT;") };

        Assert.Multiple(() =>
        {
            Assert.That(plans, Has.Count.EqualTo(1));
            Assert.That(afterCompile, Is.EqualTo(new object[] { 1, 0 }), "SELECT 1 runs, and no transaction is left open");
            Assert.That(afterFailure, Is.EqualTo(new object[] { 1, 0 }));
        });
    }

    /// <remarks>
    /// SqlClient's connection resiliency would otherwise replace the killed session with a new one where SHOWPLAN is
    /// off, and run the next command: measured on SQL Server 2025, SELECT 1 then came back as 1.
    /// </remarks>
    [Test]
    public void SessionLostWhileShowplanIsOn_FailsTheNextCommandRatherThanRunningIt()
    {
        var resilient = new SqlConnectionStringBuilder(_db.ConnectionString)
        {
            Pooling = false, ConnectRetryCount = 1, ConnectRetryInterval = 1
        }.ConnectionString;
        using var conn = new SqlConnection(resilient);
        conn.Open();
        Owner.BeginShowplan(conn);

        using (var admin = new SqlConnection(_db.ConnectionString))
        {
            admin.Open();
            Execute(admin, $"KILL {conn.ServerProcessId};");
        }
        // SqlClient tries to recover a connection it finds broken when it is about to send on it.
        Thread.Sleep(1000);

        Assert.Throws<SqlException>(() => Scalar(conn, "SELECT 1;"));
    }

    [Test]
    public void PooledConnection_AfterACallThatCompiledAndOneThatFailed_RunsQueriesAgain()
    {
        // One connection in a pool of its own, so that the next open gets the very one the reader used.
        var pooled = new SqlConnectionStringBuilder(_db.ConnectionString)
        {
            Pooling = true, MaxPoolSize = 1, ApplicationName = "EstimatedPlanPoolTest"
        }.ConnectionString;
        var reader = new SchemaReader(pooled);

        reader.GetEstimatedPlan("QuoteTotals", "dbo", "@d = '2025-03-01'", null, 0, 40);
        Assert.Throws<ToolInputException>(() => reader.GetEstimatedPlan("WithSelectInto", null, "@d = '2025-03-01'", null, 0, 40));

        using var conn = new SqlConnection(pooled);
        conn.Open();
        Assert.That(Scalar(conn, "SELECT 1;"), Is.EqualTo(1));
    }

    #endregion

    #region Permissions

    [Test]
    public void Owner_CheckPermissions_MarksTheEstimatedPlanComplete() =>
        Assert.That(EstimatedPlanArea(Parse(Owner.CheckPermissions())).GetProperty("status").GetString(), Is.EqualTo("complete"));

    [Test]
    public void Reader_WithoutShowplan_IsToldWhichGrantAddsIt()
    {
        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        var ex = Assert.Throws<ToolInputException>(() => reader.GetEstimatedPlan(null, null, null, "SELECT COUNT(*) FROM dbo.Quote", 0, 40));
        var report = Parse(reader.CheckPermissions());
        var area = EstimatedPlanArea(report);

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("needs SHOWPLAN"));
            Assert.That(ex.Hint, Does.StartWith($"GRANT SHOWPLAN TO [{TestDatabase.ReaderLogin}];"));
            Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
            Assert.That(area.GetProperty("grant").GetString(), Is.EqualTo($"GRANT SHOWPLAN TO [{TestDatabase.ReaderLogin}];"));
            Assert.That(report.GetProperty("grant_script").GetString(), Does.Contain("GRANT SHOWPLAN"));
        });
    }

    [Test]
    public void ViewerWithShowplan_CompilesAQuery_AndAProcedureOnlyWithExecute()
    {
        var viewer = _db.ReaderAs(TestDatabase.ViewerLogin);
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, $"GRANT SHOWPLAN TO [{TestDatabase.ViewerLogin}];");
        try
        {
            var query = Parse(viewer.GetEstimatedPlan(null, null, null, "SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = '2025-03-01'", 0, 40));
            var withoutExecute = Assert.Throws<ToolInputException>(() => viewer.GetEstimatedPlan("QuoteCount", null, "'2025-03-01', 1", null, 0, 40));
            var area = EstimatedPlanArea(Parse(viewer.CheckPermissions()));

            Execute(conn, $"GRANT EXECUTE ON dbo.QuoteCount TO [{TestDatabase.ViewerLogin}];");
            var procedure = Parse(viewer.GetEstimatedPlan("QuoteCount", null, "'2025-03-01', 1", null, 0, 40));

            Assert.Multiple(() =>
            {
                Assert.That(query.GetProperty("statements")[0].GetProperty("has_plan").GetBoolean(), Is.True);
                Assert.That(withoutExecute!.Message, Does.Contain("needs EXECUTE"));
                Assert.That(withoutExecute.Hint, Does.Contain("run the procedure").And.Contain("'query'"));
                Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("complete"));
                Assert.That(area.GetProperty("note").GetString(), Does.Contain("EXECUTE"));
                Assert.That(CompiledValues(procedure.GetProperty("statements")[0])["@book"], Is.EqualTo("(1)"));
            });
        }
        finally
        {
            Execute(conn, $"REVOKE EXECUTE ON dbo.QuoteCount FROM [{TestDatabase.ViewerLogin}];");
            Execute(conn, $"REVOKE SHOWPLAN FROM [{TestDatabase.ViewerLogin}];");
        }
    }

    /// <remarks>Without VIEW DEFINITION, SQL Server hides a procedure the login cannot execute, so it reads as missing.</remarks>
    [Test]
    public void ReaderWithShowplan_DoesNotSeeAProcedureItCannotExecute()
    {
        var reader = _db.ReaderAs(TestDatabase.ReaderLogin);
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, $"GRANT SHOWPLAN TO [{TestDatabase.ReaderLogin}];");
        try
        {
            var ex = Assert.Throws<ToolInputException>(() => reader.GetEstimatedPlan("QuoteCount", null, "'2025-03-01', 1", null, 0, 40));

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.StartWith("No stored procedure named 'QuoteCount'"));
                Assert.That(ex.Hint, Does.Contain("EXECUTE"));
            });
        }
        finally
        {
            Execute(conn, $"REVOKE SHOWPLAN FROM [{TestDatabase.ReaderLogin}];");
        }
    }

    [Test]
    public void ShowplanDenied_IsCalledADeny_WithNoGrantToRun()
    {
        var viewer = _db.ReaderAs(TestDatabase.ViewerLogin);
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, $"GRANT SHOWPLAN TO [{TestDatabase.ViewerLogin}];");
        Execute(conn, $"DENY SHOWPLAN TO [{TestDatabase.ViewerLogin}];");
        try
        {
            var ex = Assert.Throws<ToolInputException>(() => viewer.GetEstimatedPlan(null, null, null, "SELECT COUNT(*) FROM dbo.Quote", 0, 40));
            var report = Parse(viewer.CheckPermissions());
            var area = EstimatedPlanArea(report);

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.Contain($"denied here to [{TestDatabase.ViewerLogin}]"));
                Assert.That(ex.Hint, Does.StartWith("No GRANT lifts a DENY"));
                Assert.That(area.GetProperty("status").GetString(), Is.EqualTo("unavailable"));
                Assert.That(area.GetProperty("grant").ValueKind, Is.EqualTo(JsonValueKind.Null));
                Assert.That(report.GetProperty("grant_script").ValueKind == JsonValueKind.Null
                            || !report.GetProperty("grant_script").GetString()!.Contains("SHOWPLAN"), Is.True);
            });
        }
        finally
        {
            Execute(conn, $"REVOKE SHOWPLAN FROM [{TestDatabase.ViewerLogin}];");
        }
    }

    [Test]
    public void NarrowLoginWithExecute_CompilesTheProcedure_ButNotAQueryOnWhatItCannotRead()
    {
        var narrow = _db.ReaderAs(TestDatabase.NarrowLogin);
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, $"GRANT SHOWPLAN TO [{TestDatabase.NarrowLogin}];");
        try
        {
            var procedure = Parse(narrow.GetEstimatedPlan("QuoteCountForApp", null, "@d = '2025-03-01'", null, 0, 40));
            var query = Assert.Throws<ToolInputException>(() =>
                narrow.GetEstimatedPlan(null, null, null, "SELECT COUNT(*) FROM dbo.Quote WHERE ReferenceDate = '2025-03-01'", 0, 40));

            Assert.Multiple(() =>
            {
                Assert.That(procedure.GetProperty("statements")[0].GetProperty("has_plan").GetBoolean(), Is.True,
                    "ownership chaining: compiling the procedure needs no SELECT on what it reads");
                Assert.That(query!.Message, Does.Contain("(error 229)"));
            });
        }
        finally
        {
            Execute(conn, $"REVOKE SHOWPLAN FROM [{TestDatabase.NarrowLogin}];");
        }
    }

    private static JsonElement EstimatedPlanArea(JsonElement report) =>
        report.GetProperty("tools").EnumerateArray().Single(t => t.GetProperty("area").GetString() == "estimated_plan");

    #endregion

    private static int Count(string sql)
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        return (int)Scalar(conn, sql)!;
    }

    private static SqlCommand NewCommand(SqlConnection conn, string sql)
    {
        var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return cmd;
    }

    private static object? Scalar(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return cmd.ExecuteScalar();
    }

    private static void Execute(SqlConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
