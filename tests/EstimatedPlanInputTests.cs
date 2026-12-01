// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using Elekto.Mcp.Sql.Data;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// What get_estimated_plan accepts in 'query' and 'parameters', decided by the T-SQL parser before anything is
/// sent, and the calls it refuses before connecting. No SQL Server is involved: the reader at the end cannot
/// even connect.
/// </summary>
[TestFixture]
public class EstimatedPlanInputTests
{
    #region query

    [TestCase("SELECT * INTO dbo.Copia FROM dbo.Instrumento", TestName = "Query_Refuses_SelectInto")]
    [TestCase("SELECT * INTO #Copia FROM dbo.Instrumento", TestName = "Query_Refuses_SelectIntoATemporaryTable")]
    [TestCase("DELETE FROM dbo.Instrumento", TestName = "Query_Refuses_Delete")]
    [TestCase("UPDATE dbo.Instrumento SET Ativo = 0", TestName = "Query_Refuses_Update")]
    [TestCase("INSERT INTO dbo.Instrumento (Codigo, Descricao) VALUES ('X', N'X')", TestName = "Query_Refuses_Insert")]
    [TestCase("WITH c AS (SELECT 1 AS a) DELETE FROM dbo.Instrumento", TestName = "Query_Refuses_DeleteAfterACommonTableExpression")]
    [TestCase("EXEC dbo.sp_ObterInstrumento 1", TestName = "Query_Refuses_Exec")]
    [TestCase("SELECT 1 AS a; DELETE FROM dbo.Instrumento", TestName = "Query_Refuses_ASecondStatementAfterASemicolon")]
    [TestCase("SELECT 1 AS a DELETE FROM dbo.Instrumento", TestName = "Query_Refuses_ASecondStatementWithNoSeparator")]
    [TestCase("SELECT 1 AS a\nGO\nSELECT 2 AS b", TestName = "Query_Refuses_ASecondBatchAfterGo")]
    [TestCase("DECLARE @d date = '2025-01-02'; SELECT * FROM financeiro.Posicao WHERE DataRef = @d", TestName = "Query_Refuses_ADeclaredVariable")]
    [TestCase("SELECT * FROM financeiro.Posicao WHERE DataRef = @d", TestName = "Query_Refuses_AVariable")]
    [TestCase("SELECT * FROM #Posicao", TestName = "Query_Refuses_ATemporaryTable")]
    [TestCase("SELECT * FROM @Posicao", TestName = "Query_Refuses_ATableVariable")]
    [TestCase("SELECT * FROM OPENQUERY(Remote, 'DELETE FROM dbo.Instrumento')", TestName = "Query_Refuses_OpenQuery")]
    [TestCase("SELECT * FROM OPENROWSET(BULK 'c:/secret.txt', SINGLE_CLOB) AS x", TestName = "Query_Refuses_OpenRowsetBulk")]
    [TestCase("SELECT * FROM PRODSRV.financeiro.dbo.Posicao", TestName = "Query_Refuses_ATableOnALinkedServer")]
    [TestCase(@"SELECT * FROM sys.dm_os_file_exists(N'\\host\share\x')", TestName = "Query_Refuses_FileExistsOnAShare")]
    [TestCase("SELECT NEXT VALUE FOR dbo.Sequencia", TestName = "Query_Refuses_NextValueFor")]
    [TestCase("SELECT FROM dbo.Instrumento", TestName = "Query_Refuses_WhatDoesNotParse")]
    public void Query_Refuses(string query)
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery(query));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'query'"));
            Assert.That(ex.Hint, Is.Not.Null.And.Not.Empty);
            Assert.That(ex.Example, Is.Not.Null, "A worked example is what turns the retry into a fix.");
        });
    }

    [TestCase("SELECT * FROM financeiro.Posicao WHERE DataRef = '2025-01-02'", TestName = "Query_Accepts_ASelectWithALiteral")]
    [TestCase("WITH c AS (SELECT InstrumentoId FROM financeiro.Posicao) SELECT i.Codigo FROM dbo.Instrumento i JOIN c ON c.InstrumentoId = i.InstrumentoId",
        TestName = "Query_Accepts_ACommonTableExpression")]
    [TestCase("SELECT Codigo FROM dbo.Instrumento UNION ALL SELECT Codigo FROM dbo.Instrumento", TestName = "Query_Accepts_AUnion")]
    [TestCase("SELECT COUNT(*) FROM financeiro.Posicao OPTION (RECOMPILE, MAXDOP 1)", TestName = "Query_Accepts_QueryHints")]
    [TestCase("SELECT 1 AS a;", TestName = "Query_Accepts_AClosingSemicolon")]
    [TestCase("-- the positions of a day\nSELECT * FROM financeiro.Posicao /* all of them */", TestName = "Query_Accepts_Comments")]
    [TestCase("SELECT @@SPID AS spid", TestName = "Query_Accepts_ASystemValue")]
    [TestCase("SELECT * FROM ElektoMcpTest.financeiro.Posicao", TestName = "Query_Accepts_ATableInAnotherDatabaseOfThisServer")]
    [TestCase("SELECT * FROM dbo.fn_InstrumentosVencendoEm(30)", TestName = "Query_Accepts_AUserDefinedFunction")]
    [TestCase("SELECT Codigo FROM dbo.Instrumento WHERE Descricao = '@d; DELETE FROM #t'", TestName = "Query_Accepts_WhatLooksRefusedInsideAString")]
    [TestCase("SELECT * FROM ##Posicao", TestName = "Query_Accepts_AGlobalTemporaryTable")]
    public void Query_Accepts(string query) =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireSelectQuery(query));

    [Test]
    public void Query_Names_AreEveryIdentifierAndTheDatabasesOfThreePartNames()
    {
        var names = ClauseValidator.RequireSelectQuery("SELECT p.DataRef FROM ElektoMcpTest.financeiro.Posicao p");

        Assert.Multiple(() =>
        {
            Assert.That(names.Names, Is.EquivalentTo(new[] { "p", "DataRef", "ElektoMcpTest", "financeiro", "Posicao" }));
            Assert.That(names.Databases, Is.EquivalentTo(new[] { "ElektoMcpTest" }));
        });
    }

    [Test]
    public void Query_Into_SaysToLeaveItOut()
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery("SELECT * INTO #c FROM dbo.Instrumento"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Is.EqualTo("'query' is a SELECT ... INTO, which creates a table."));
            Assert.That(ex.Hint, Does.Contain("Leave INTO out"));
        });
    }

    [Test]
    public void Query_Variable_SaysToWriteTheValue()
    {
        var ex = Assert.Throws<ToolInputException>(() =>
            ClauseValidator.RequireSelectQuery("SELECT * FROM financeiro.Posicao WHERE DataRef = @d"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("@d"));
            Assert.That(ex.Hint, Does.Contain("literal").And.Contain("'procedure'"));
        });
    }

    [Test]
    public void Query_NextValueFor_GivesAnExampleOfItsOwnParameter() =>
        Assert.That(
            (Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery("SELECT NEXT VALUE FOR dbo.Sequencia"))!
                .Example as IDictionary<string, string>)?.Keys,
            Is.EquivalentTo(new[] { "query" }));

    [Test]
    public void Query_Exec_PointsToTheProcedureMode() =>
        Assert.That(Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery("EXEC dbo.sp_ObterInstrumento 1"))!.Hint,
            Does.Contain("'procedure'"));

    [Test]
    public void Query_LinkedServer_IsNamedWithTheToolThatRefusedIt()
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery("SELECT * FROM PRODSRV.db.dbo.T"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'query' names [PRODSRV].[db].[dbo].[T]"));
            Assert.That(ex.Hint, Does.StartWith("get_estimated_plan reads only through the connection"));
        });
    }

    [Test]
    public void Query_LongerThanTheLimit_IsRefused()
    {
        var query = "SELECT Codigo FROM dbo.Instrumento WHERE Codigo IN ("
                    + string.Join(", ", Enumerable.Range(0, 4_000).Select(i => $"'C{i:D5}'")) + ")";
        var length = query.Length.ToString("N0", CultureInfo.InvariantCulture);

        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSelectQuery(query));

        Assert.That(ex!.Message, Is.EqualTo($"'query' is {length} characters long, and get_estimated_plan accepts up to 32,768."));
    }

    /// <remarks>
    /// A whole query may be twice as long as a clause, and so nest twice as deep; this is the shape that took
    /// the most stack when measured, at the longest a query may be.
    /// </remarks>
    [Test]
    public void Query_DeepestNestingThatFits_DoesNotOverflowTheStack()
    {
        const string head = "SELECT 1 AS a WHERE ", open = "-(", middle = "1", close = ")", tail = " = 1";
        var depth = (ClauseValidator.MaxQueryLength - head.Length - middle.Length - tail.Length) / (open.Length + close.Length);
        var query = head + string.Concat(Enumerable.Repeat(open, depth)) + middle + string.Concat(Enumerable.Repeat(close, depth)) + tail;

        Assert.DoesNotThrow(() => ClauseValidator.RequireSelectQuery(query));
    }

    [Test]
    public void ReadAsRefusedFunction_InAQuery_SaysTheQueryIsChecked()
    {
        var ex = ClauseValidator.ReadAsRefusedFunction("query", "dm_os_file_exists ", "dm_os_file_exists");

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.StartWith("'query' names dm_os_file_exists<U+0020>"));
            Assert.That(ex.Hint, Does.Contain("get_estimated_plan asks SQL Server how it reads every name in 'query'"));
        });
    }

    #endregion

    #region parameters

    [Test]
    public void Parameters_ByName_AreReadAsTheirValues()
    {
        var arguments = ClauseValidator.RequireArgumentList("@d = '2026-11-27', @book = 3");

        Assert.That(arguments, Is.EqualTo(new[]
        {
            new ProcedureArgument("@d", ProcedureArgumentKind.Value, "2026-11-27", Quoted: true),
            new ProcedureArgument("@book", ProcedureArgumentKind.Value, "3")
        }));
    }

    [Test]
    public void Parameters_InOrder_ThenByName_AreReadAsAnExecReadsThem()
    {
        var arguments = ClauseValidator.RequireArgumentList("'2026-11-27', 3, @x = -1.5");

        Assert.That(arguments, Is.EqualTo(new[]
        {
            new ProcedureArgument(null, ProcedureArgumentKind.Value, "2026-11-27", Quoted: true),
            new ProcedureArgument(null, ProcedureArgumentKind.Value, "3"),
            new ProcedureArgument("@x", ProcedureArgumentKind.Value, "-1.5")
        }));
    }

    [Test]
    public void Parameters_EveryKindOfLiteral_IsKeptAsSqlServerReadsIt()
    {
        var arguments = ClauseValidator.RequireArgumentList(
            "@a = N'Itaú', @b = 0xAB01, @c = $12.50, @e = 1e3, @f = NULL, @g = DEFAULT, @h = -7, @j = 'it''s', @k = -$3");

        Assert.That(arguments, Is.EqualTo(new[]
        {
            new ProcedureArgument("@a", ProcedureArgumentKind.Value, "Itaú", Quoted: true),
            new ProcedureArgument("@b", ProcedureArgumentKind.Value, "0xAB01"),
            new ProcedureArgument("@c", ProcedureArgumentKind.Value, "12.50"),
            new ProcedureArgument("@e", ProcedureArgumentKind.Value, "1e3"),
            new ProcedureArgument("@f", ProcedureArgumentKind.Null, null),
            new ProcedureArgument("@g", ProcedureArgumentKind.Default, null),
            new ProcedureArgument("@h", ProcedureArgumentKind.Value, "-7"),
            new ProcedureArgument("@j", ProcedureArgumentKind.Value, "it's", Quoted: true),
            new ProcedureArgument("@k", ProcedureArgumentKind.Value, "-3")
        }));
    }

    /// <remarks>SQL Server reads $-5 and $ -5 as -5.0000, and -$-5 as 5.0000.</remarks>
    [TestCase("@a = $-5", "-5", TestName = "Parameters_MoneyWithItsSignAfterTheSymbol_KeepsTheSign")]
    [TestCase("@a = $ -5", "-5", TestName = "Parameters_MoneyWithASpaceBeforeItsSign_KeepsTheSign")]
    [TestCase("@a = -$-5", "5", TestName = "Parameters_NegatedNegativeMoney_IsPositive")]
    [TestCase("@a = -$5", "-5", TestName = "Parameters_NegatedMoney_IsNegative")]
    public void Parameters_SignedMoney_IsReadAsSqlServerReadsIt(string parameters, string expected) =>
        Assert.That(ClauseValidator.RequireArgumentList(parameters).Single().Text, Is.EqualTo(expected));

    /// <remarks>
    /// Measured on SQL Server 2025: 0xABC is 0x0ABC, and a backslash at the end of a line inside a string is dropped
    /// with the line break, so 'PETR\ and 4' on the next line is PETR4.
    /// </remarks>
    [TestCase("@a = 0xABC", "0x0ABC", false, TestName = "Parameters_BinaryWithAnOddNumberOfDigits_GetsItsLeadingZero")]
    [TestCase("@a = 'PETR\\\n4'", "PETR4", true, TestName = "Parameters_BackslashAtTheEndOfALine_IsDroppedWithTheLineBreak")]
    [TestCase("@a = 'PETR\\\r\n4'", "PETR4", true, TestName = "Parameters_BackslashBeforeACarriageReturn_IsDroppedWithTheLineBreak")]
    [TestCase("@a = 'C:\\dir\\file'", "C:\\dir\\file", true, TestName = "Parameters_BackslashInsideALine_IsKept")]
    [TestCase("@a = 007", "007", false, TestName = "Parameters_UnquotedNumber_IsMarkedAsUnquoted")]
    public void Parameters_Literal_IsReadAsSqlServerReadsIt(string parameters, string expected, bool quoted) =>
        Assert.That(ClauseValidator.RequireArgumentList(parameters).Single(),
            Is.EqualTo(new ProcedureArgument("@a", ProcedureArgumentKind.Value, expected, quoted)));

    [Test]
    public void Parameters_WithAComment_KeepTheValueOnly() =>
        Assert.That(ClauseValidator.RequireArgumentList("@a = 'x' -- the code"),
            Is.EqualTo(new[] { new ProcedureArgument("@a", ProcedureArgumentKind.Value, "x", Quoted: true) }));

    [TestCase("EXEC dbo.p @a = 1", TestName = "Parameters_Refuse_TheWholeExec")]
    [TestCase("@a = abc", TestName = "Parameters_Refuse_ABareWord")]
    [TestCase("@a = @v", TestName = "Parameters_Refuse_AVariable")]
    [TestCase("@a = @v OUTPUT", TestName = "Parameters_Refuse_Output")]
    [TestCase("@a = 1 WITH RECOMPILE", TestName = "Parameters_Refuse_AnOptionOfExec")]
    [TestCase("@a = 1; DROP TABLE dbo.Instrumento", TestName = "Parameters_Refuse_ASecondStatement")]
    [TestCase("@a = 1, 2", TestName = "Parameters_Refuse_AValueInOrderAfterANamedOne")]
    [TestCase("@a = GETDATE()", TestName = "Parameters_Refuse_AFunction")]
    [TestCase("@a = 'x' + 'y'", TestName = "Parameters_Refuse_AnExpression")]
    [TestCase("@a = 'unterminated", TestName = "Parameters_Refuse_AnUnterminatedString")]
    public void Parameters_Refuse(string parameters)
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireArgumentList(parameters));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'parameters'"));
            Assert.That(ex.Hint, Is.Not.Null.And.Not.Empty);
            Assert.That(ex.Example, Is.Not.Null);
        });
    }

    [Test]
    public void Parameters_ParseFailure_CountsFromTheCallersFirstCharacter() =>
        Assert.That(Assert.Throws<ToolInputException>(() => ClauseValidator.RequireArgumentList("@a = 1, 2"))!.Message,
            Does.Contain("stopped at character 9"));

    #endregion

    #region Without SHOWPLAN

    [Test]
    public void MissingShowplan_NamesTheGrant_AndWarnsOfADeny()
    {
        var ex = SchemaReader.MissingShowplan(new SchemaReader.ShowplanAccess(false, false, [], "reader"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Is.EqualTo("Compiling a plan needs SHOWPLAN on the database, which this login lacks."));
            Assert.That(ex.Hint, Does.StartWith("GRANT SHOWPLAN TO [reader];").And.Contain("DENY"));
        });
    }

    [Test]
    public void ShowplanDeniedToARole_NamesTheRole_AndOffersNoGrant()
    {
        var access = new SchemaReader.ShowplanAccess(false, false, ["NoPlans", "reader"], "reader");
        var ex = SchemaReader.MissingShowplan(access);

        Assert.Multiple(() =>
        {
            Assert.That(access.Denied, Is.True);
            Assert.That(ex.Message, Does.EndWith("it is denied here to [NoPlans], [reader]."));
            Assert.That(ex.Hint, Does.Not.Contain("GRANT SHOWPLAN"));
        });
    }

    [TestCase("PC", "a CLR procedure", TestName = "NotTransactSql_ClrProcedure_IsCalledOne")]
    [TestCase("X", "an extended stored procedure", TestName = "NotTransactSql_ExtendedProcedure_IsCalledOne")]
    public void NotTransactSql_SaysWhatTheProcedureIs_AndPointsToQuery(string type, string kind)
    {
        var ex = SchemaReader.NotTransactSql("[dbo].[ClrProc]", type);

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.StartWith($"[dbo].[ClrProc] is {kind}"));
            Assert.That(ex.Hint, Does.Contain("'query'"));
        });
    }

    /// <remarks>ALTER TRACE implies SHOWPLAN in every database, so only a DENY can take it away.</remarks>
    [Test]
    public void ShowplanMissingDespiteAlterTrace_IsCalledADeny()
    {
        var access = new SchemaReader.ShowplanAccess(false, true, [], "reader");
        var ex = SchemaReader.MissingShowplan(access);

        Assert.Multiple(() =>
        {
            Assert.That(access.Denied, Is.True);
            Assert.That(ex.Message, Does.Contain("ALTER TRACE").And.Contain("DENY"));
            Assert.That(ex.Hint, Does.Not.Contain("GRANT SHOWPLAN"));
        });
    }

    #endregion

    #region Through get_estimated_plan, before any connection

    /// <summary>A reader with nowhere to connect, so that reaching SQL Server shows as a failed connection.</summary>
    private static SchemaReader Unreachable() =>
        new(() => throw new InvalidOperationException("This reader must never connect."));

    [TestCase(null, null, null, null, 0, 40, TestName = "EstimatedPlan_NeitherProcedureNorQuery_IsRefused")]
    [TestCase("sp_ObterInstrumento", null, null, "SELECT 1 AS a", 0, 40, TestName = "EstimatedPlan_BothProcedureAndQuery_AreRefused")]
    [TestCase(null, "dbo", null, "SELECT 1 AS a", 0, 40, TestName = "EstimatedPlan_SchemaWithAQuery_IsRefused")]
    [TestCase(null, null, "@a = 1", "SELECT 1 AS a", 0, 40, TestName = "EstimatedPlan_ParametersWithAQuery_AreRefused")]
    [TestCase("dbo.sp_ObterInstrumento", null, null, null, 0, 40, TestName = "EstimatedPlan_ASchemaPrefixInTheName_IsRefused")]
    [TestCase("sp_ObterInstrumento", null, "@InstrumentoId = @v", null, 0, 40, TestName = "EstimatedPlan_AVariableInTheParameters_IsRefused")]
    [TestCase(null, null, null, "DELETE FROM dbo.Instrumento", 0, 40, TestName = "EstimatedPlan_ADelete_IsRefusedBeforeConnecting")]
    [TestCase(null, null, null, "SELECT * FROM PRODSRV.db.dbo.T", 0, 40, TestName = "EstimatedPlan_ALinkedServer_IsRefusedBeforeConnecting")]
    [TestCase(null, null, null, "SELECT 1 AS a", -1, 40, TestName = "EstimatedPlan_ANegativeStatement_IsRefused")]
    [TestCase(null, null, null, "SELECT 1 AS a", 0, 0, TestName = "EstimatedPlan_NoOperators_IsRefused")]
    public void EstimatedPlan_IsRefusedBeforeConnecting(
        string? procedure, string? schema, string? parameters, string? query, int statement, int maxOperators) =>
        Assert.Throws<ToolInputException>(() =>
            Unreachable().GetEstimatedPlan(procedure, schema, parameters, query, statement, maxOperators));

    [TestCase("sp_ObterInstrumento", "dbo", "@InstrumentoId = 1", null, TestName = "EstimatedPlan_AProcedureWithValues_GoesOnToConnect")]
    [TestCase("sp_ObterInstrumento", null, null, null, TestName = "EstimatedPlan_AProcedureWithoutValues_GoesOnToConnect")]
    [TestCase(null, null, null, "SELECT * FROM financeiro.Posicao WHERE DataRef = '2025-01-02'", TestName = "EstimatedPlan_ASelect_GoesOnToConnect")]
    [TestCase(null, null, null, "SELECT * FROM sys.[dm_os_file_exists ](N'C:/x')", TestName = "EstimatedPlan_ALookAlikeOfARefusedName_GoesOnToAskSqlServer")]
    public void EstimatedPlan_WellFormedCall_GoesOnToConnect(string? procedure, string? schema, string? parameters, string? query) =>
        Assert.Throws<ConnectionFailedException>(() =>
            Unreachable().GetEstimatedPlan(procedure, schema, parameters, query, 0, 40));

    #endregion
}
