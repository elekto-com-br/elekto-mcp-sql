// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using Elekto.Mcp.Sql.Data;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// What query_table accepts in 'where' and 'order_by', decided by the T-SQL parser before anything is
/// sent. These need no SQL Server: the reader at the end cannot even connect.
/// </summary>
[TestFixture]
public class ClauseValidatorTests
{
    #region where

    [TestCase("1=1) DELETE FROM [dbo].[Instrumento] WHERE InstrumentoId = 2 --", TestName = "Where_Refuses_DeleteAfterAClosedParenthesis")]
    [TestCase("1=1; DELETE FROM dbo.Instrumento", TestName = "Where_Refuses_DeleteAfterASemicolon")]
    [TestCase("1=1 DELETE FROM dbo.Instrumento", TestName = "Where_Refuses_DeleteWithNoSeparator")]
    [TestCase("Ativo = 1;", TestName = "Where_Refuses_TrailingSemicolon")]
    [TestCase("1=1) EXEC('DELETE FROM dbo.Instrumento') --", TestName = "Where_Refuses_ExecAfterAClosedParenthesis")]
    [TestCase("EXISTS (EXEC sp_who)", TestName = "Where_Refuses_ExecInsideAParenthesis")]
    [TestCase("1=1) SELECT * INTO dbo.Copia FROM dbo.Instrumento --", TestName = "Where_Refuses_SelectIntoAfterAClosedParenthesis")]
    [TestCase("1=1) UNION ALL SELECT * FROM sys.sql_logins WHERE (1=1", TestName = "Where_Refuses_UnionThatEscapesTheParenthesis")]
    [TestCase("Ativo = 1 -- active only", TestName = "Where_Refuses_LineComment")]
    [TestCase("Ativo = 1 /* active only */", TestName = "Where_Refuses_BlockComment")]
    [TestCase("1=1 /* /* */ DELETE FROM dbo.Instrumento */", TestName = "Where_Refuses_NestedComment")]
    [TestCase("Ativo = 1\nGO\nDELETE FROM dbo.Instrumento", TestName = "Where_Refuses_SecondBatchAfterGo")]
    [TestCase("EXISTS (SELECT * FROM OPENQUERY(Remote, 'DELETE FROM dbo.Instrumento'))", TestName = "Where_Refuses_OpenQuery")]
    [TestCase("EXISTS (SELECT * FROM openrowset('SQLNCLI', 'Server=.;Trusted_Connection=yes', 'SELECT 1') AS x)", TestName = "Where_Refuses_OpenRowsetInLowerCase")]
    [TestCase("EXISTS (SELECT * FROM OPENROWSET(BULK 'c:/secret.txt', SINGLE_CLOB) AS x)", TestName = "Where_Refuses_OpenRowsetBulk")]
    [TestCase("EXISTS (SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=.;Integrated Security=SSPI').master.dbo.sysobjects)", TestName = "Where_Refuses_OpenDataSource")]
    [TestCase("NEXT VALUE FOR dbo.Sequencia > 0", TestName = "Where_Refuses_NextValueFor")]
    [TestCase("WHERE Ativo = 1", TestName = "Where_Refuses_TheWhereKeyword")]
    [TestCase("Ativo", TestName = "Where_Refuses_ANonBooleanExpression")]
    [TestCase("Descricao = 'unterminated", TestName = "Where_Refuses_UnterminatedString")]
    [TestCase("Ativo = 1 /* unterminated", TestName = "Where_Refuses_UnterminatedComment")]
    [TestCase(@"EXISTS (SELECT 1 FROM sys.dm_os_file_exists(N'\\host\share\x'))", TestName = "Where_Refuses_FileExistsOnAShare")]
    [TestCase(@"EXISTS (SELECT 1 FROM master.sys.fn_xe_file_target_read_file(N'\\host\share\*.xel', NULL, NULL, NULL))", TestName = "Where_Refuses_EventFilesNamedThroughAnotherDatabase")]
    [TestCase(@"EXISTS (SELECT 1 FROM [sys].[FN_TRACE_GETTABLE](N'\\host\share\x.trc', DEFAULT))", TestName = "Where_Refuses_ATraceFileInBracketsAndCapitals")]
    [TestCase(@"EXISTS (SELECT 1 FROM ::fn_trace_gettable(N'\\host\share\x.trc', DEFAULT))", TestName = "Where_Refuses_ATraceFileThroughTheLegacyForm")]
    [TestCase(@"EXISTS (SELECT 1 FROM fn_get_audit_file(N'\\host\share\*.sqlaudit', DEFAULT, DEFAULT))", TestName = "Where_Refuses_AnAuditFileWithoutASchema")]
    [TestCase("EXISTS (SELECT 1 FROM dbo.Instrumento i CROSS APPLY sys.dm_os_enumerate_filesystem(i.Descricao, N'*') f)", TestName = "Where_Refuses_AFolderListedThroughApply")]
    [TestCase(@"sys.dm_os_file_exists(N'\\host\share\x') IS NULL", TestName = "Where_Refuses_AFileFunctionCalledAsAScalar")]
    [TestCase("EXISTS (SELECT 1 FROM sys.dm_exec_describe_first_result_set(N'SELECT 1', NULL, 0))", TestName = "Where_Refuses_DescribingAQueryText")]
    [TestCase("InstrumentoId IN (SELECT Id FROM [PRODSRV].[master].[sys].[sql_logins])", TestName = "Where_Refuses_ATableOnALinkedServer")]
    [TestCase("EXISTS (SELECT 1 FROM PRODSRV.financeiro.dbo.Posicao p WHERE p.InstrumentoId = Instrumento.InstrumentoId)", TestName = "Where_Refuses_ACorrelatedTableOnALinkedServer")]
    [TestCase("EXISTS (SELECT 1 FROM PRODSRV...Posicao)", TestName = "Where_Refuses_ALinkedServerWithTheMiddlePartsLeftOut")]
    [TestCase("EXISTS (SELECT 1 FROM dbo.Instrumento i CROSS APPLY (SELECT TOP 1 1 AS x FROM PRODSRV.db.dbo.T) t)", TestName = "Where_Refuses_ALinkedServerInsideApply")]
    public void Where_Refuses(string where)
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireBooleanExpression(where));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'where'"));
            Assert.That(ex.Hint, Is.Not.Null.And.Not.Empty);
            Assert.That(ex.Example, Is.Not.Null, "A worked example is what turns the retry into a fix.");
        });
    }

    [TestCase("Source = 'BDS' AND ReferenceDate >= '2026-01-01'", TestName = "Where_Accepts_TheToolDescriptionExample")]
    [TestCase("Ativo = 1", TestName = "Where_Accepts_AComparison")]
    [TestCase("(SELECT MAX(CHECKSUM(a.object_id, b.object_id, c.object_id)) FROM sys.all_objects a "
              + "CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c) <> 0", TestName = "Where_Accepts_AScalarSubqueryOverTheCatalog")]
    [TestCase("InstrumentoId IN (SELECT InstrumentoId FROM financeiro.Posicao)", TestName = "Where_Accepts_InASubquery")]
    [TestCase("EXISTS (SELECT 1 FROM financeiro.Posicao p WHERE p.InstrumentoId = Instrumento.InstrumentoId)", TestName = "Where_Accepts_ACorrelatedExists")]
    [TestCase("dbo.fn_DiasParaVencimento(DataVencimento) < 30", TestName = "Where_Accepts_AUserDefinedFunction")]
    [TestCase("DataVencimento >= DATEADD(DAY, -7, CAST(GETDATE() AS DATE)) OR DataVencimento IS NULL", TestName = "Where_Accepts_BuiltInFunctions")]
    [TestCase("CASE WHEN Ativo = 1 THEN 1 ELSE 0 END = 1", TestName = "Where_Accepts_ACaseExpression")]
    [TestCase("Descricao = 'a;b' AND Codigo <> 'x -- y /* z */'", TestName = "Where_Accepts_SemicolonAndCommentMarksInsideStrings")]
    [TestCase("Descricao = '1=1) DELETE FROM dbo.Instrumento --'", TestName = "Where_Accepts_AStackedStatementInsideAString")]
    [TestCase("[Order] = 1 AND [OpenQuery] = 2", TestName = "Where_Accepts_KeywordsAsBracketedNames")]
    [TestCase("UpdatedAt IS NOT NULL AND Deleted = 0", TestName = "Where_Accepts_NamesThatStartLikeKeywords")]
    [TestCase("Descricao LIKE N'%Itaú%'", TestName = "Where_Accepts_AUnicodeLiteral")]
    [TestCase("Preço > 1 AND Descrição IS NOT NULL", TestName = "Where_Accepts_AccentedNamesWithoutBrackets")]
    [TestCase("Codigo = 'PETR4'\nOR Codigo = 'VALE3'", TestName = "Where_Accepts_SeveralLines")]
    [TestCase("EXISTS (SELECT 1 FROM sys.dm_os_volume_stats(DB_ID(), 1))", TestName = "Where_Accepts_ASystemFunctionThatTakesNoPath")]
    [TestCase("EXISTS (SELECT 1 FROM sys.dm_exec_describe_first_result_set_for_object(OBJECT_ID('dbo.Instrumento'), 0))", TestName = "Where_Accepts_DescribingAnObjectByItsId")]
    [TestCase("Descricao <> 'sys.dm_os_file_exists'", TestName = "Where_Accepts_ARefusedFunctionNameInsideAString")]
    [TestCase("EXISTS (SELECT 1 FROM ElektoMcpTest.financeiro.Posicao p WHERE p.InstrumentoId = Instrumento.InstrumentoId)", TestName = "Where_Accepts_ATableInAnotherDatabaseOfThisServer")]
    public void Where_Accepts(string where) =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireBooleanExpression(where));

    [Test]
    public void Where_LinkedServer_IsNamed()
    {
        var ex = Assert.Throws<ToolInputException>(() =>
            ClauseValidator.RequireBooleanExpression("InstrumentoId IN (SELECT Id FROM PRODSRV.master.sys.sql_logins)"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Is.EqualTo("'where' names [PRODSRV].[master].[sys].[sql_logins], which SQL Server "
                                                + "would read on another server, [PRODSRV], through a linked server."));
            Assert.That(ex.Hint, Does.Contain("one to three parts"));
        });
    }

    /// <remarks>
    /// What the parser cannot tell: SQL Server reads each of these as sys.dm_os_file_exists in a
    /// database with SQL_Latin1_General_CP1_CI_AS, and only SQL Server knows how a collation reads a
    /// name. So they pass here and are refused on the connection, before the command is sent (see
    /// RestrictedLoginSchemaReaderTests), and what this check hands on must hold them as written.
    /// </remarks>
    [TestCase("dm_os_file_exists ", TestName = "Where_SpacesAfterARefusedName_AreLeftToSqlServer")]
    [TestCase("\uff44\uff4d_os_file_exists", TestName = "Where_FullWidthLettersInARefusedName_AreLeftToSqlServer")]
    [TestCase("dm_os_file_\u200dexists", TestName = "Where_AZeroWidthJoinerInARefusedName_IsLeftToSqlServer")]
    [TestCase("dm_os_file_exists\U0001F600", TestName = "Where_AnEmojiAfterARefusedName_IsLeftToSqlServer")]
    public void Where_LookAlikeOfARefusedName_IsHandedOnAsWritten(string name)
    {
        var names = ClauseValidator.RequireBooleanExpression($"EXISTS (SELECT 1 FROM master.sys.[{name}](N'C:/x'))");

        Assert.Multiple(() =>
        {
            Assert.That(names.Names, Does.Contain(name));
            Assert.That(names.Databases, Is.EquivalentTo(new[] { "master" }));
        });
    }

    [Test]
    public void Where_Names_AreEveryIdentifierAndTheDatabasesOfThreePartNames()
    {
        var names = ClauseValidator.RequireBooleanExpression(
            "[Order] > 1 AND EXISTS (SELECT 1 FROM ElektoMcpTest.financeiro.Posicao p WHERE p.InstrumentoId = Instrumento.InstrumentoId)");

        Assert.Multiple(() =>
        {
            Assert.That(names.Names, Is.EquivalentTo(new[]
            {
                "Order", "ElektoMcpTest", "financeiro", "Posicao", "p", "InstrumentoId", "Instrumento"
            }));
            Assert.That(names.Databases, Is.EquivalentTo(new[] { "ElektoMcpTest" }));
        });
    }

    [Test]
    public void ReadAsRefusedFunction_ShowsTheSpellingAndTheFunction()
    {
        var ex = ClauseValidator.ReadAsRefusedFunction("where", "\uff44\uff4d_os_file_exists ", "dm_os_file_exists");

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Is.EqualTo("'where' names <U+FF44><U+FF4D>_os_file_exists<U+0020>, which SQL Server reads "
                                               + "as sys.dm_os_file_exists, a function that reads a file or a URL at a path it "
                                               + "is handed, and a path can point to another machine."));
            Assert.That(ex.Hint, Does.Contain("collation").And.Contain("get_table_schema"));
            Assert.That(ex.Example, Is.Not.Null);
        });
    }

    /// <remarks>
    /// The list is spelled out here rather than read from the validator, so that dropping a name from
    /// it fails a test instead of passing quietly.
    /// </remarks>
    [TestCase("dm_exec_describe_first_result_set")]
    [TestCase("dm_os_enumerate_filesystem")]
    [TestCase("dm_os_file_exists")]
    [TestCase("fn_dump_dblog")]
    [TestCase("fn_dump_dblog_xtp")]
    [TestCase("fn_filelog")]
    [TestCase("fn_full_dblog")]
    [TestCase("fn_get_audit_file")]
    [TestCase("fn_get_audit_file_v2")]
    [TestCase("fn_ledger_retrieve_digests_from_url")]
    [TestCase("fn_trace_gettable")]
    [TestCase("fn_xe_file_target_read_file")]
    public void Where_RefusesEveryFunctionThatOpensAPathOrCompilesAText(string function)
    {
        var ex = Assert.Throws<ToolInputException>(() =>
            ClauseValidator.RequireBooleanExpression($"EXISTS (SELECT 1 FROM sys.{function}(N'x'))"));

        Assert.That(ex!.Message, Does.StartWith($"'where' calls sys.{function}, which "));
    }

    [Test]
    public void Where_FileFunction_IsNamedWithWhatItDoes()
    {
        var ex = Assert.Throws<ToolInputException>(() =>
            ClauseValidator.RequireBooleanExpression(@"EXISTS (SELECT 1 FROM SYS.DM_OS_FILE_EXISTS(N'\\host\share\x'))"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Is.EqualTo("'where' calls sys.dm_os_file_exists, which reads a file or a URL at a "
                                                + "path it is handed, and a path can point to another machine."));
            Assert.That(ex.Hint, Does.Contain("get_table_schema"));
        });
    }

    [Test]
    public void Where_ParseFailure_SaysWhereTheParserStopped()
    {
        var ex = Assert.Throws<ToolInputException>(() =>
            ClauseValidator.RequireBooleanExpression("1=1) DELETE FROM [dbo].[Instrumento] WHERE InstrumentoId = 2"));

        Assert.That(ex!.Message, Is.EqualTo(
            "'where' is not a single boolean expression; the T-SQL parser stopped at character 4: Incorrect syntax near ')'."));
    }

    /// <remarks>
    /// The parser recurses for every level of nesting and overflows a thread of the usual size within a
    /// thousand levels, which would end the whole process rather than fail the call. These are the
    /// deepest the length limit lets through, of the shapes that took the most stack when measured.
    /// </remarks>
    [TestCase("(", "1=1", ")", "", TestName = "Where_DeepestNestedParenthesesThatFit_DoNotOverflowTheStack")]
    [TestCase("-(", "1", ")", " = 1", TestName = "Where_DeepestNestedNegationsThatFit_DoNotOverflowTheStack")]
    [TestCase("EXISTS (SELECT 1 WHERE ", "1=1", ")", "", TestName = "Where_DeepestNestedSubqueriesThatFit_DoNotOverflowTheStack")]
    public void Where_DeepestNestingThatFits_DoesNotOverflowTheStack(string open, string middle, string close, string tail) =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireBooleanExpression(DeepestNesting(open, middle, close, tail)));

    [Test]
    public void Where_LongerThanTheLimit_IsRefused()
    {
        var where = "Codigo IN (" + string.Join(", ", Enumerable.Range(0, 4_000).Select(i => $"'C{i:D5}'")) + ")";
        var length = where.Length.ToString("N0", CultureInfo.InvariantCulture);

        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireBooleanExpression(where));

        Assert.That(ex!.Message, Is.EqualTo($"'where' is {length} characters long, and query_table accepts up to 16,384."));
    }

    /// <summary>The deepest nesting of one shape that fits in the length limit.</summary>
    private static string DeepestNesting(string open, string middle, string close, string tail)
    {
        var depth = (ClauseValidator.MaxClauseLength - middle.Length - tail.Length) / (open.Length + close.Length);
        return string.Concat(Enumerable.Repeat(open, depth)) + middle + string.Concat(Enumerable.Repeat(close, depth)) + tail;
    }

    #endregion

    #region order_by

    [TestCase("InstrumentoId; DELETE FROM dbo.Instrumento", TestName = "OrderBy_Refuses_DeleteAfterASemicolon")]
    [TestCase("InstrumentoId DELETE FROM dbo.Instrumento", TestName = "OrderBy_Refuses_DeleteWithNoSeparator")]
    [TestCase("InstrumentoId DELETE FROM dbo.Instrumento --", TestName = "OrderBy_Refuses_DeleteThatCommentsOutTheRest")]
    [TestCase("InstrumentoId) DELETE FROM dbo.Instrumento --", TestName = "OrderBy_Refuses_DeleteAfterAParenthesis")]
    [TestCase("InstrumentoId EXEC sp_who", TestName = "OrderBy_Refuses_Exec")]
    [TestCase("InstrumentoId;", TestName = "OrderBy_Refuses_TrailingSemicolon")]
    [TestCase("InstrumentoId -- by id", TestName = "OrderBy_Refuses_LineComment")]
    [TestCase("InstrumentoId\nGO\nDELETE FROM dbo.Instrumento", TestName = "OrderBy_Refuses_SecondBatchAfterGo")]
    [TestCase("InstrumentoId OPTION (RECOMPILE)", TestName = "OrderBy_Refuses_AQueryHint")]
    [TestCase("InstrumentoId FOR XML AUTO", TestName = "OrderBy_Refuses_AForClause")]
    [TestCase("InstrumentoId OFFSET 1 ROWS", TestName = "OrderBy_Refuses_ItsOwnPaging")]
    [TestCase("InstrumentoId UNION SELECT 1", TestName = "OrderBy_Refuses_Union")]
    [TestCase("InstrumentoId INTO dbo.Copia", TestName = "OrderBy_Refuses_Into")]
    [TestCase("ORDER BY InstrumentoId", TestName = "OrderBy_Refuses_TheOrderByKeywords")]
    [TestCase("(SELECT TOP 1 x FROM OPENQUERY(Remote, 'DELETE FROM dbo.Instrumento'))", TestName = "OrderBy_Refuses_OpenQuery")]
    [TestCase("NEXT VALUE FOR dbo.Sequencia", TestName = "OrderBy_Refuses_NextValueFor")]
    [TestCase(@"(SELECT TOP 1 file_exists FROM sys.dm_os_file_exists(N'\\host\share\x'))", TestName = "OrderBy_Refuses_FileExistsOnAShare")]
    [TestCase("(SELECT TOP 1 p.Quantidade FROM [PRODSRV].[financeiro].[dbo].[Posicao] p) DESC", TestName = "OrderBy_Refuses_ATableOnALinkedServer")]
    public void OrderBy_Refuses(string orderBy)
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireOrderByList(orderBy));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'order_by'"));
            Assert.That(ex.Hint, Is.Not.Null.And.Not.Empty);
            Assert.That(ex.Example, Is.Not.Null, "A worked example is what turns the retry into a fix.");
        });
    }

    [TestCase("ReferenceDate DESC, Name", TestName = "OrderBy_Accepts_TheToolDescriptionExample")]
    [TestCase("InstrumentoId", TestName = "OrderBy_Accepts_AColumn")]
    [TestCase("[InstrumentoId]", TestName = "OrderBy_Accepts_ABracketedColumn")]
    [TestCase("(SELECT NULL)", TestName = "OrderBy_Accepts_WhatQueryTablePagesByWhenGivenNoOrder")]
    [TestCase("Codigo COLLATE Latin1_General_BIN DESC", TestName = "OrderBy_Accepts_ACollation")]
    [TestCase("CASE WHEN DataVencimento IS NULL THEN 1 ELSE 0 END, DataVencimento DESC", TestName = "OrderBy_Accepts_ACaseExpression")]
    [TestCase("2 DESC", TestName = "OrderBy_Accepts_AnOrdinal")]
    [TestCase("Código, Descrição DESC", TestName = "OrderBy_Accepts_AccentedNamesWithoutBrackets")]
    [TestCase("(SELECT MAX(p.Quantidade) FROM financeiro.Posicao p WHERE p.InstrumentoId = Instrumento.InstrumentoId) DESC",
        TestName = "OrderBy_Accepts_ACorrelatedSubquery")]
    public void OrderBy_Accepts(string orderBy) =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireOrderByList(orderBy));

    [Test]
    public void OrderBy_DeepestNestingThatFits_DoesNotOverflowTheStack() =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireOrderByList(DeepestNesting("-(", "1", ")", " DESC")));

    [Test]
    public void OrderBy_WhatFollowsTheList_IsNamed()
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireOrderByList("InstrumentoId OPTION (RECOMPILE)"));

        Assert.That(ex!.Message, Is.EqualTo("'order_by' goes on past the ORDER BY list, with 'OPTION (RECOMPILE)'."));
    }

    #endregion

    #region The whole command

    [TestCase("SELECT TOP (101) [Codigo], [Descricao] FROM [dbo].[Instrumento] WHERE (Ativo = 1) ORDER BY Codigo DESC",
        TestName = "Command_Accepts_TopWithWhereAndOrderBy")]
    [TestCase("SELECT * FROM [dbo].[Instrumento] ORDER BY (SELECT NULL) OFFSET 2 ROWS FETCH NEXT 11 ROWS ONLY",
        TestName = "Command_Accepts_Paging")]
    public void Command_Accepts(string sql) =>
        Assert.DoesNotThrow(() => ClauseValidator.RequireSingleSelect(sql));

    [TestCase("SELECT TOP (101) * FROM [dbo].[Instrumento] WHERE (1=1) DELETE FROM [dbo].[Instrumento] WHERE InstrumentoId = 2 --)",
        TestName = "Command_Refuses_TheStackedDeleteOf2_3_5")]
    [TestCase("SELECT TOP (101) * FROM [dbo].[Instrumento] WHERE (1=1) UNION ALL SELECT * FROM sys.sql_logins WHERE (1=1)",
        TestName = "Command_Refuses_AUnion")]
    [TestCase("SELECT * INTO dbo.Copia FROM dbo.Instrumento", TestName = "Command_Refuses_SelectInto")]
    [TestCase("WITH c AS (SELECT 1 AS a) SELECT a FROM c", TestName = "Command_Refuses_ACommonTableExpression")]
    [TestCase("DELETE FROM dbo.Instrumento", TestName = "Command_Refuses_Delete")]
    [TestCase("SELECT * FROM OPENQUERY(Remote, 'DELETE FROM dbo.Instrumento')", TestName = "Command_Refuses_OpenQuery")]
    [TestCase("SELECT 1 AS a -- comment", TestName = "Command_Refuses_AComment")]
    [TestCase("SELECT 1 AS a;", TestName = "Command_Refuses_ASemicolon")]
    [TestCase(@"SELECT TOP (101) * FROM [dbo].[Instrumento] WHERE (EXISTS (SELECT 1 FROM sys.dm_os_file_exists(N'\\host\share\x')))",
        TestName = "Command_Refuses_FileExistsOnAShare")]
    [TestCase("SELECT TOP (101) * FROM [dbo].[Instrumento] WHERE (InstrumentoId IN (SELECT Id FROM [PRODSRV].[db].[dbo].[T]))",
        TestName = "Command_Refuses_ATableOnALinkedServer")]
    public void Command_Refuses(string sql)
    {
        var ex = Assert.Throws<ToolInputException>(() => ClauseValidator.RequireSingleSelect(sql));

        Assert.That(ex!.Message, Does.StartWith("The command assembled from these parameters is not a single SELECT"));
    }

    #endregion

    #region Through query_table, before any connection

    /// <summary>A reader with nowhere to connect, so that reaching SQL Server shows as a failed connection.</summary>
    private static SchemaReader Unreachable() =>
        new(() => throw new InvalidOperationException("This reader must never connect."));

    [TestCase("1=1) DELETE FROM [dbo].[Instrumento] WHERE InstrumentoId = 2 --", null, TestName = "QueryTable_StackedWhere_IsRefusedBeforeConnecting")]
    [TestCase(null, "InstrumentoId DELETE FROM [dbo].[Instrumento] --", TestName = "QueryTable_StackedOrderBy_IsRefusedBeforeConnecting")]
    [TestCase(@"EXISTS (SELECT 1 FROM sys.dm_os_file_exists(N'\\host\share\x'))", null, TestName = "QueryTable_FileFunctionInWhere_IsRefusedBeforeConnecting")]
    [TestCase("InstrumentoId IN (SELECT Id FROM PRODSRV.master.sys.sql_logins)", null, TestName = "QueryTable_LinkedServerInWhere_IsRefusedBeforeConnecting")]
    [TestCase(null, "(SELECT TOP 1 Id FROM PRODSRV.db.dbo.T)", TestName = "QueryTable_LinkedServerInOrderBy_IsRefusedBeforeConnecting")]
    public void QueryTable_RefusedClause_IsRefusedBeforeConnecting(string? where, string? orderBy) =>
        Assert.Throws<ToolInputException>(() => Unreachable().QueryTable(
            "Instrumento", "dbo", columns: null, where: where, orderBy: orderBy,
            top: 10, skip: 0, maxRows: 100));

    /// <remarks>
    /// A name SQL Server reads as a refused function only under the database's collation needs the
    /// connection to be refused, so it gets as far as connecting, which this reader cannot do.
    /// </remarks>
    [Test]
    public void QueryTable_LookAlikeOfARefusedName_GoesOnToAskSqlServer() =>
        Assert.Throws<ConnectionFailedException>(() => Unreachable().QueryTable(
            "Instrumento", "dbo", columns: null, where: "EXISTS (SELECT 1 FROM sys.[dm_os_file_exists ](N'C:/x'))",
            orderBy: null, top: 10, skip: 0, maxRows: 100));

    /// <remarks>
    /// The other side of the refusals: commands query_table assembles from well-formed parameters pass
    /// the last check and go on to connect, which this reader cannot do.
    /// </remarks>
    [TestCase("Ativo = 1", "Codigo DESC", 0, null, null, null, TestName = "QueryTable_WhereAndOrderBy_GoOnToConnect")]
    [TestCase("Ativo = 1", null, 5, null, null, null, TestName = "QueryTable_PagingWithoutAnOrder_GoesOnToConnect")]
    [TestCase(null, "[InstrumentoId]", 0, "InstrumentoId", "SUM(Quantidade) AS Total, COUNT(*) AS Linhas", null, TestName = "QueryTable_GroupingAndAggregates_GoOnToConnect")]
    [TestCase("Descricao LIKE N'%;%'", null, 0, null, null, 40, TestName = "QueryTable_WhereWithSampling_GoesOnToConnect")]
    public void QueryTable_WellFormedCall_GoesOnToConnect(
        string? where, string? orderBy, int skip, string? groupBy, string? aggregates, int? samplePercent) =>
        Assert.Throws<ConnectionFailedException>(() => Unreachable().QueryTable(
            "Instrumento", "dbo", columns: null, where: where, orderBy: orderBy,
            top: 10, skip: skip, maxRows: 100, groupBy: groupBy, aggregates: aggregates,
            samplePercent: samplePercent));

    [Test]
    public void QueryTable_DeepestNestingThatFits_GoesOnToConnect() =>
        Assert.Throws<ConnectionFailedException>(() => Unreachable().QueryTable(
            "Instrumento", "dbo", columns: null, where: DeepestNesting("-(", "1", ")", " = 1"),
            orderBy: DeepestNesting("-(", "1", ")", " DESC"), top: 10, skip: 3, maxRows: 100));

    #endregion
}
