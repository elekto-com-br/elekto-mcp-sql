// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// The plan summary against showplans written for the purpose, in the shapes SQL Server 2025 records in
/// the Query Store: a hash aggregate over a nested loop that seeks a date index and looks up the clustered
/// key 300 times, with statistics, warnings on the statement and on operators, and a missing index; and
/// smaller plans for IF conditions, cursors, IN lists, hash and merge joins and index spools. No server
/// is involved.
/// </summary>
[TestFixture]
public class ShowplanSummaryTests
{
    private const string Plan = """
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.6" Build="15.0.4510.2">
          <BatchSequence><Batch><Statements>
            <StmtSimple StatementText="SELECT SecurityId, SUM(Price) FROM dbo.PriceHistory WHERE ReferenceDate &gt;= @d GROUP BY SecurityId"
                        StatementId="1" StatementType="SELECT" StatementSubTreeCost="1.0" StatementEstRows="50"
                        StatementOptmLevel="FULL" CardinalityEstimationModelVersion="150" QueryHash="0x1A" QueryPlanHash="0x2B">
              <QueryPlan DegreeOfParallelism="1" NonParallelPlanReason="MaxDOPSetToOne" CachedPlanSize="40"
                         CompileTime="3" CompileCPU="3" CompileMemory="400">
                <MemoryGrantInfo SerialRequiredMemory="1024" SerialDesiredMemory="2048" />
                <OptimizerStatsUsage>
                  <StatisticsInfo Database="[Db]" Schema="[dbo]" Table="[PriceHistory]" Statistics="[IX_PriceHistory_ReferenceDate]"
                                  ModificationCount="300" SamplingPercent="100" LastUpdate="2026-11-28T10:00:00.00" />
                </OptimizerStatsUsage>
                <Warnings>
                  <PlanAffectingConvert ConvertIssue="Seek Plan" Expression="CONVERT_IMPLICIT(nvarchar(20),[Code],0)=[@code]" />
                </Warnings>
                <MissingIndexes>
                  <MissingIndexGroup Impact="85.5">
                    <MissingIndex Database="[Db]" Schema="[dbo]" Table="[PriceHistory]">
                      <ColumnGroup Usage="EQUALITY"><Column Name="[ReferenceDate]" ColumnId="2" /></ColumnGroup>
                      <ColumnGroup Usage="INCLUDE"><Column Name="[SecurityId]" ColumnId="3" /><Column Name="[Price]" ColumnId="4" /></ColumnGroup>
                    </MissingIndex>
                  </MissingIndexGroup>
                </MissingIndexes>
                <RelOp NodeId="0" PhysicalOp="Hash Match" LogicalOp="Aggregate" EstimateRows="50" EstimatedTotalSubtreeCost="1.0"
                       Parallel="0" EstimatedExecutionMode="Row" EstimateRebinds="0" EstimateRewinds="0">
                  <OutputList />
                  <Hash>
                    <RelOp NodeId="1" PhysicalOp="Nested Loops" LogicalOp="Inner Join" EstimateRows="300"
                           EstimatedTotalSubtreeCost="0.8" EstimateRebinds="0" EstimateRewinds="0">
                      <OutputList />
                      <Warnings NoJoinPredicate="1" />
                      <NestedLoops Optimized="0">
                        <RelOp NodeId="2" PhysicalOp="Index Seek" LogicalOp="Index Seek" EstimateRows="1.25" EstimatedRowsRead="1.25"
                               TableCardinality="20000" EstimatedTotalSubtreeCost="0.0032" EstimateRebinds="0" EstimateRewinds="0">
                          <OutputList />
                          <Warnings>
                            <ColumnsWithNoStatistics>
                              <ColumnReference Database="[Db]" Schema="[dbo]" Table="[PriceHistory]" Column="Code" />
                            </ColumnsWithNoStatistics>
                          </Warnings>
                          <IndexScan Ordered="1" ScanDirection="FORWARD">
                            <Object Database="[Db]" Schema="[dbo]" Table="[PriceHistory]" Index="[IX_PriceHistory_ReferenceDate]" IndexKind="NonClustered" />
                            <SeekPredicates>
                              <SeekPredicateNew>
                                <SeekKeys>
                                  <StartRange ScanType="GE">
                                    <RangeColumns><ColumnReference Schema="[dbo]" Table="[PriceHistory]" Column="ReferenceDate" /></RangeColumns>
                                    <RangeExpressions><ScalarOperator ScalarString="[@d]" /></RangeExpressions>
                                  </StartRange>
                                </SeekKeys>
                              </SeekPredicateNew>
                            </SeekPredicates>
                          </IndexScan>
                        </RelOp>
                        <RelOp NodeId="3" PhysicalOp="Clustered Index Seek" LogicalOp="Clustered Index Seek" EstimateRows="1"
                               TableCardinality="20000" EstimatedTotalSubtreeCost="0.6" EstimateRebinds="299" EstimateRewinds="0">
                          <OutputList />
                          <IndexScan Lookup="1" Ordered="1">
                            <Object Database="[Db]" Schema="[dbo]" Table="[PriceHistory]" Index="[PK_PriceHistory]" IndexKind="Clustered" />
                            <SeekPredicates>
                              <SeekPredicateNew><SeekKeys><Prefix ScanType="EQ">
                                <RangeColumns><ColumnReference Column="PriceHistoryId" /></RangeColumns>
                                <RangeExpressions><ScalarOperator ScalarString="[Db].[dbo].[PriceHistory].[PriceHistoryId]" /></RangeExpressions>
                              </Prefix></SeekKeys></SeekPredicateNew>
                            </SeekPredicates>
                          </IndexScan>
                        </RelOp>
                      </NestedLoops>
                    </RelOp>
                  </Hash>
                </RelOp>
                <ParameterList>
                  <ColumnReference Column="@d" ParameterDataType="date" ParameterCompiledValue="'2025-07-20'" />
                </ParameterList>
              </QueryPlan>
            </StmtSimple>
          </Statements></Batch></BatchSequence>
        </ShowPlanXML>
        """;

    private static JsonElement Statement(int maxOperators = 40) =>
        JsonSerializer.SerializeToElement(ShowplanSummary.Summarize(Plan, maxOperators))
            .GetProperty("statements")[0];

    private static JsonElement Operator(JsonElement statement, int nodeId) =>
        statement.GetProperty("operators").EnumerateArray().Single(o => o.GetProperty("node_id").GetInt32() == nodeId);

    [Test]
    public void Statement_CarriesTheEstimatesAndHowTheOptimizerWorked()
    {
        var statement = Statement();

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("statement_type").GetString(), Is.EqualTo("SELECT"));
            Assert.That(statement.GetProperty("estimated_rows").GetDouble(), Is.EqualTo(50));
            Assert.That(statement.GetProperty("cardinality_estimation_model").GetInt32(), Is.EqualTo(150));
            Assert.That(statement.GetProperty("degree_of_parallelism").GetInt32(), Is.EqualTo(1));
            Assert.That(statement.GetProperty("non_parallel_plan_reason").GetString(), Is.EqualTo("MaxDOPSetToOne"));
            Assert.That(statement.GetProperty("memory_grant_kb").GetProperty("serial_desired_memory").GetDouble(), Is.EqualTo(2048));
        });
    }

    [Test]
    public void Statement_CarriesTheCompiledParameterValues()
    {
        var parameter = Statement().GetProperty("parameters")[0];

        Assert.Multiple(() =>
        {
            Assert.That(parameter.GetProperty("name").GetString(), Is.EqualTo("@d"));
            Assert.That(parameter.GetProperty("type").GetString(), Is.EqualTo("date"));
            Assert.That(parameter.GetProperty("compiled_value").GetString(), Is.EqualTo("'2025-07-20'"));
        });
    }

    [Test]
    public void Statement_CarriesTheStatisticsTheOptimizerUsed_AsRowsUnderTheirColumns()
    {
        var statement = Statement();
        var columns = statement.GetProperty("statistics_columns").EnumerateArray().Select(c => c.GetString()).ToList();
        var statistics = statement.GetProperty("statistics_used")[0];

        Assert.Multiple(() =>
        {
            Assert.That(statistics[columns.IndexOf("table")].GetString(), Is.EqualTo("[dbo].[PriceHistory]"));
            Assert.That(statistics[columns.IndexOf("statistics")].GetString(), Is.EqualTo("[IX_PriceHistory_ReferenceDate]"));
            Assert.That(statistics[columns.IndexOf("modification_count")].GetInt64(), Is.EqualTo(300));
        });
    }

    [TestCase("[Db].[Feeder].[Instrument].[Mkt] as [i].[Mkt]=(10)", "[i].[Mkt]=(10)")]
    [TestCase("[Db].[dbo].[PriceHistory].[PriceHistoryId]", "[PriceHistory].[PriceHistoryId]")]
    [TestCase("[@d]", "[@d]")]
    public void Predicates_LoseTheDatabaseAndSchemaOfEachColumn(string scalar, string expected) =>
        Assert.That(ShowplanSummary.ShortenNames(scalar), Is.EqualTo(expected));

    private static JsonElement Warning(JsonElement statement, string type) =>
        statement.GetProperty("warnings").EnumerateArray().Single(w => w.GetProperty("type").GetString() == type);

    [Test]
    public void Statement_CarriesItsWarningsAndThoseOfItsOperators_WithTheirNodes()
    {
        var statement = Statement();
        var convert = Warning(statement, "PlanAffectingConvert");
        var noJoin = Warning(statement, "NoJoinPredicate");
        var noStatistics = Warning(statement, "ColumnsWithNoStatistics");

        Assert.Multiple(() =>
        {
            Assert.That(convert.GetProperty("convert_issue").GetString(), Is.EqualTo("Seek Plan"));
            Assert.That(convert.TryGetProperty("node_id", out _), Is.False, "a statement warning is on no operator");
            Assert.That(noJoin.GetProperty("node_id").GetInt32(), Is.EqualTo(1), "an attribute of the operator's Warnings");
            Assert.That(noStatistics.GetProperty("node_id").GetInt32(), Is.EqualTo(2));
            Assert.That(noStatistics.GetProperty("columns").EnumerateArray().Select(c => c.GetString()),
                Is.EqualTo(new[] { "[PriceHistory].Code" }));
            Assert.That(Operator(statement, 1).GetProperty("warnings")[0].GetString(), Is.EqualTo("NoJoinPredicate"));
        });
    }

    [Test]
    public void Statement_CarriesTheMissingIndex()
    {
        var index = Statement().GetProperty("missing_indexes")[0];

        Assert.Multiple(() =>
        {
            Assert.That(index.GetProperty("impact").GetDouble(), Is.EqualTo(85.5));
            Assert.That(index.GetProperty("equality").EnumerateArray().Select(c => c.GetString()), Is.EqualTo(new[] { "[ReferenceDate]" }));
            Assert.That(index.GetProperty("include").EnumerateArray().Select(c => c.GetString()), Is.EqualTo(new[] { "[SecurityId]", "[Price]" }));
            Assert.That(index.TryGetProperty("inequality", out _), Is.False);
        });
    }

    [Test]
    public void Operators_SayWhatTheyReadAndHow()
    {
        var statement = Statement();
        var seek = Operator(statement, 2);
        var lookup = Operator(statement, 3);

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("operators_total").GetInt32(), Is.EqualTo(4));
            Assert.That(seek.GetProperty("access").GetString(), Is.EqualTo("seek"));
            Assert.That(seek.GetProperty("object").GetString(), Is.EqualTo("[dbo].[PriceHistory].[IX_PriceHistory_ReferenceDate]"));
            Assert.That(seek.GetProperty("seek_predicate").GetString(), Is.EqualTo("ReferenceDate >= [@d]"));
            Assert.That(seek.GetProperty("est_rows").GetDouble(), Is.EqualTo(1.25));
            Assert.That(seek.GetProperty("table_rows").GetDouble(), Is.EqualTo(20000));
            Assert.That(seek.GetProperty("parent_id").GetInt32(), Is.EqualTo(1));
            Assert.That(seek.GetProperty("depth").GetInt32(), Is.EqualTo(2));
            Assert.That(lookup.GetProperty("access").GetString(), Is.EqualTo("lookup"));
            Assert.That(lookup.GetProperty("est_executions").GetDouble(), Is.EqualTo(300));
        });
    }

    [Test]
    public void Operators_ShareTheCostAsSsmsShowsIt()
    {
        var statement = Statement();

        Assert.Multiple(() =>
        {
            // The lookup's subtree costs 0.6 of 1.0 and has no child, so it is 60% of the plan.
            Assert.That(Operator(statement, 3).GetProperty("cost_percent").GetDouble(), Is.EqualTo(60));
            // The aggregate costs 1.0 less its child's 0.8.
            Assert.That(Operator(statement, 0).GetProperty("cost_percent").GetDouble(), Is.EqualTo(20));
            Assert.That(statement.GetProperty("operators").EnumerateArray().Sum(o => o.GetProperty("cost_percent").GetDouble()),
                Is.EqualTo(100).Within(0.2));
        });
    }

    [Test]
    public void Operators_BeyondTheLimit_KeepTheCostliestAndEverythingAboveIt()
    {
        var statement = Statement(maxOperators: 1);
        var shown = statement.GetProperty("operators").EnumerateArray().Select(o => o.GetProperty("node_id").GetInt32()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(shown, Is.EqualTo(new[] { 0, 1, 3 }), "the lookup, its nested loop and the aggregate above it");
            Assert.That(statement.GetProperty("operators_shown").GetInt32(), Is.EqualTo(3));
            Assert.That(statement.GetProperty("operators_total").GetInt32(), Is.EqualTo(4));
            Assert.That(Warning(statement, "ColumnsWithNoStatistics").GetProperty("node_id").GetInt32(), Is.EqualTo(2),
                "the seek is cut, but its warning still reaches the statement");
        });
    }

    [Test]
    public void StatementWithoutAPlan_SaysSo()
    {
        const string stub = """
            <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.6" Build="17.0">
              <BatchSequence><Batch><Statements>
                <StmtSimple StatementText="EXEC sp_executesql N'SELECT 1'" StatementId="1" StatementType="EXECUTE PROC" />
              </Statements></Batch></BatchSequence>
            </ShowPlanXML>
            """;

        var statement = JsonSerializer.SerializeToElement(ShowplanSummary.Summarize(stub, 40)).GetProperty("statements")[0];

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("has_plan").GetBoolean(), Is.False);
            Assert.That(statement.GetProperty("statement_type").GetString(), Is.EqualTo("EXECUTE PROC"));
            Assert.That(statement.TryGetProperty("operators", out _), Is.False);
        });
    }

    /// <summary>A plan document around the given statements, as the Query Store stores one.</summary>
    private static string Showplan(string statements) => $"""
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.599" Build="17.0.5045.3">
          <BatchSequence><Batch><Statements>{statements}</Statements></Batch></BatchSequence>
        </ShowPlanXML>
        """;

    private static JsonElement Summary(string statements, int maxOperators = 40) =>
        JsonSerializer.SerializeToElement(ShowplanSummary.Summarize(Showplan(statements), maxOperators));

    /// <summary>A clustered index scan of dbo.Item, the leaf the smaller plans below share.</summary>
    private const string ItemScan = """
        <RelOp NodeId="9" PhysicalOp="Clustered Index Scan" LogicalOp="Clustered Index Scan" EstimateRows="541"
               EstimatedTotalSubtreeCost="0.125" TableCardinality="20000">
          <OutputList />
          <IndexScan Ordered="0">
            <Object Database="[Db]" Schema="[dbo]" Table="[Item]" Index="[PK_Item]" IndexKind="Clustered" />
            <Predicate><ScalarOperator ScalarString="[Db].[dbo].[Item].[Category]=(3)" /></Predicate>
          </IndexScan>
        </RelOp>
        """;

    [Test]
    public void IfCondition_IsSummarizedFromTheConditionsPlan()
    {
        var summary = Summary($"""
            <StmtCond StatementText="IF EXISTS (SELECT 1 FROM dbo.Item WHERE Category = 3)" StatementId="1"
                      StatementType="COND WITH QUERY" StatementSubTreeCost="0.125" StatementEstRows="1">
              <Condition>
                <QueryPlan CachedPlanSize="24" CompileTime="19">{ItemScan}</QueryPlan>
              </Condition>
              <Then><Statements /></Then>
            </StmtCond>
            """);
        var statement = summary.GetProperty("statements")[0];

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(1));
            Assert.That(statement.GetProperty("statement_type").GetString(), Is.EqualTo("COND WITH QUERY"));
            Assert.That(statement.GetProperty("has_plan").GetBoolean(), Is.True);
            Assert.That(statement.GetProperty("operators")[0].GetProperty("predicate").GetString(), Is.EqualTo("[Item].[Category]=(3)"));
        });
    }

    [Test]
    public void Cursor_IsSummarizedPerOperation()
    {
        var summary = Summary($"""
            <StmtCursor StatementText="DECLARE c CURSOR KEYSET FOR SELECT Id FROM dbo.Item WHERE Category = 3" StatementId="1"
                        StatementType="DECLARE CURSOR">
              <CursorPlan CursorName="c" CursorActualType="Keyset" CursorRequestedType="Keyset">
                <Operation OperationType="PopulateQuery"><QueryPlan CachedPlanSize="24">{ItemScan}</QueryPlan></Operation>
                <Operation OperationType="FetchQuery"><QueryPlan CachedPlanSize="24">{ItemScan}</QueryPlan></Operation>
              </CursorPlan>
            </StmtCursor>
            """);
        var statements = summary.GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements.Select(s => s.GetProperty("cursor_operation").GetString()),
                Is.EqualTo(new[] { "PopulateQuery", "FetchQuery" }));
            Assert.That(statements.All(s => s.GetProperty("cursor_type").GetString() == "Keyset"), Is.True);
            Assert.That(statements.All(s => s.GetProperty("operators_total").GetInt32() == 1), Is.True);
        });
    }

    [Test]
    public void PlanWithNoStatementItReads_SaysSo()
    {
        var summary = Summary("""<StmtUseDb StatementText="USE Db" StatementId="1" StatementType="USE DATABASE" />""");

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(0));
            Assert.That(summary.GetProperty("note").GetString(), Does.Contain("none of the statements"));
        });
    }

    private static string Seek(params string[] groups) => $"""
        <StmtSimple StatementText="SELECT Id FROM dbo.Item" StatementId="1" StatementType="SELECT">
          <QueryPlan>
            <RelOp NodeId="0" PhysicalOp="Index Seek" LogicalOp="Index Seek" EstimateRows="2" EstimatedTotalSubtreeCost="0.01">
              <OutputList />
              <IndexScan Ordered="1">
                <Object Database="[Db]" Schema="[dbo]" Table="[Item]" Index="[IX_Item_Code]" />
                <SeekPredicates>{string.Concat(groups.Select(g => $"<SeekPredicateNew><SeekKeys>{g}</SeekKeys></SeekPredicateNew>"))}</SeekPredicates>
              </IndexScan>
            </RelOp>
          </QueryPlan>
        </StmtSimple>
        """;

    private static string Bound(string kind, string scanType, string column, string value) => $"""
        <{kind} ScanType="{scanType}">
          <RangeColumns><ColumnReference Column="{column}" /></RangeColumns>
          <RangeExpressions><ScalarOperator ScalarString="{value}" /></RangeExpressions>
        </{kind}>
        """;

    [Test]
    public void SeekOfAnInList_ReadsAsAlternatives()
    {
        var seek = Summary(Seek(Bound("Prefix", "EQ", "Code", "'C1'"), Bound("Prefix", "EQ", "Code", "'C2'")))
            .GetProperty("statements")[0].GetProperty("operators")[0];

        Assert.That(seek.GetProperty("seek_predicate").GetString(), Is.EqualTo("Code = 'C1' OR Code = 'C2'"));
    }

    [Test]
    public void SeekOfTwoRanges_KeepsEachRangeTogether()
    {
        var seek = Summary(Seek(
                Bound("StartRange", "GE", "Id", "(10)") + Bound("EndRange", "LE", "Id", "(20)"),
                Bound("StartRange", "GE", "Id", "(100)") + Bound("EndRange", "LE", "Id", "(110)")))
            .GetProperty("statements")[0].GetProperty("operators")[0];

        Assert.That(seek.GetProperty("seek_predicate").GetString(),
            Is.EqualTo("(Id >= (10) AND Id <= (20)) OR (Id >= (100) AND Id <= (110))"));
    }

    private static string Join(string physicalOp, string detail) => $"""
        <StmtSimple StatementText="SELECT ..." StatementId="1" StatementType="SELECT">
          <QueryPlan>
            <RelOp NodeId="0" PhysicalOp="{physicalOp}" LogicalOp="Inner Join" EstimateRows="60000" EstimatedTotalSubtreeCost="1">
              <OutputList />
              {detail}
            </RelOp>
          </QueryPlan>
        </StmtSimple>
        """;

    private static string Column(string table, string alias, string column) =>
        $"""<ColumnReference Database="[Db]" Schema="[dbo]" Table="[{table}]" Alias="[{alias}]" Column="{column}" />""";

    [Test]
    public void HashJoin_ShowsItsKeysAndProbeResidual()
    {
        var join = Summary(Join("Hash Match", $"""
            <Hash>
              <HashKeysBuild>{Column("Item", "i", "Id")}</HashKeysBuild>
              <HashKeysProbe>{Column("Detail", "d", "ItemId")}</HashKeysProbe>
              <ProbeResidual><ScalarOperator ScalarString="[Db].[dbo].[Detail].[ItemId] as [d].[ItemId]=[Db].[dbo].[Item].[Id] as [i].[Id]" /></ProbeResidual>
            </Hash>
            """)).GetProperty("statements")[0].GetProperty("operators")[0];

        Assert.Multiple(() =>
        {
            Assert.That(join.GetProperty("join_keys").GetString(), Is.EqualTo("[i].[Id] = [d].[ItemId]"));
            Assert.That(join.GetProperty("predicate").GetString(), Is.EqualTo("[d].[ItemId]=[i].[Id]"));
        });
    }

    [Test]
    public void MergeJoin_ShowsItsColumnsAndResidual()
    {
        var join = Summary(Join("Merge Join", $"""
            <Merge ManyToMany="0">
              <InnerSideJoinColumns>{Column("Detail", "d", "ItemId")}</InnerSideJoinColumns>
              <OuterSideJoinColumns>{Column("Item", "i", "Id")}</OuterSideJoinColumns>
              <Residual><ScalarOperator ScalarString="[Db].[dbo].[Detail].[ItemId] as [d].[ItemId]=[Db].[dbo].[Item].[Id] as [i].[Id]" /></Residual>
            </Merge>
            """)).GetProperty("statements")[0].GetProperty("operators")[0];

        Assert.Multiple(() =>
        {
            Assert.That(join.GetProperty("join_keys").GetString(), Is.EqualTo("[i].[Id] = [d].[ItemId]"));
            Assert.That(join.GetProperty("predicate").GetString(), Is.EqualTo("[d].[ItemId]=[i].[Id]"));
        });
    }

    [Test]
    public void IndexSpool_ShowsTheKeyItSeeks()
    {
        var spool = Summary(Join("Index Spool", $"""
            <Spool>
              <SeekPredicateNew><SeekKeys>{Bound("Prefix", "EQ", "A", "[Db].[dbo].[Item].[Category] as [i].[Category]")}</SeekKeys></SeekPredicateNew>
              {ItemScan}
            </Spool>
            """)).GetProperty("statements")[0].GetProperty("operators")[0];

        Assert.That(spool.GetProperty("seek_predicate").GetString(), Is.EqualTo("A = [i].[Category]"));
    }

    #region Many statements, as an estimated plan of a procedure has them

    /// <summary>A statement that scans one table at the given cost, written as a procedure's plan writes it.</summary>
    private static string Scan(string text, double cost, string table = "[dbo].[Item]") => $"""
        <StmtSimple StatementText="{text}" StatementType="SELECT" StatementSubTreeCost="{cost.ToString(System.Globalization.CultureInfo.InvariantCulture)}">
          <QueryPlan>
            <RelOp NodeId="0" PhysicalOp="Table Scan" LogicalOp="Table Scan" EstimateRows="1"
                   EstimatedTotalSubtreeCost="{cost.ToString(System.Globalization.CultureInfo.InvariantCulture)}">
              <OutputList />
              <TableScan Ordered="0"><Object Table="{table}" /></TableScan>
            </RelOp>
          </QueryPlan>
        </StmtSimple>
        """;

    private static JsonElement Summary(IReadOnlyList<string> plans, int statement) =>
        JsonSerializer.SerializeToElement(ShowplanSummary.Summarize(plans, 40, statement));

    [Test]
    public void Statements_AreNumberedInOrder_WithTheirShareOfTheWhole()
    {
        var statements = Summary(Scan("SELECT 1", 1) + Scan("SELECT 2", 3)).GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements.Select(s => s.GetProperty("statement_number").GetInt32()), Is.EqualTo(new[] { 1, 2 }));
            Assert.That(statements.Select(s => s.GetProperty("cost_percent").GetDouble()), Is.EqualTo(new[] { 25.0, 75.0 }));
        });
    }

    [Test]
    public void OneStatementAlone_HasNoShareOfTheWhole() =>
        Assert.That(Summary(Scan("SELECT 1", 1)).GetProperty("statements")[0].TryGetProperty("cost_percent", out _), Is.False);

    [Test]
    public void SemicolonThatEndedThePreviousStatement_IsLeftOutOfTheText()
    {
        var statement = Summary(Scan(";&#xa;  SELECT 2", 1)).GetProperty("statements")[0];

        Assert.Multiple(() =>
        {
            Assert.That(statement.GetProperty("statement_text").GetString(), Is.EqualTo("SELECT 2"));
            Assert.That(statement.GetProperty("statement_text_length").GetInt32(), Is.EqualTo(8));
        });
    }

    [Test]
    public void StatementOfACalledProcedure_NamesTheProcedure()
    {
        var statements = Summary($"""
            <StmtSimple StatementText="EXEC dbo.Inner @d" StatementType="EXECUTE PROC">
              <StoredProc ProcName="dbo.Inner"><Statements>{Scan("SELECT COUNT(*) FROM dbo.Item", 1)}</Statements></StoredProc>
            </StmtSimple>
            {Scan("SELECT 1", 1)}
            """).GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements, Has.Count.EqualTo(3));
            Assert.That(statements[0].TryGetProperty("called_procedure", out _), Is.False, "the call itself");
            Assert.That(statements[1].GetProperty("called_procedure").GetString(), Is.EqualTo("dbo.Inner"));
            Assert.That(statements[2].TryGetProperty("called_procedure", out _), Is.False, "back in the caller");
        });
    }

    [Test]
    public void TemporaryTablesAndTableVariables_AreNamed_AndOtherTablesAreNot()
    {
        var statements = Summary(Scan("SELECT * FROM #t", 1, "[#t]") + Scan("SELECT * FROM @t", 1, "[@t]") + Scan("SELECT 1", 1)
                                 + Scan("SELECT * FROM ##t", 1, "[##t]"))
            .GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements[0].GetProperty("temporary_tables").EnumerateArray().Select(t => t.GetString()), Is.EqualTo(new[] { "#t" }));
            Assert.That(statements[1].GetProperty("temporary_tables").EnumerateArray().Select(t => t.GetString()), Is.EqualTo(new[] { "@t" }));
            Assert.That(statements[2].TryGetProperty("temporary_tables", out _), Is.False);
            Assert.That(statements[3].TryGetProperty("temporary_tables", out _), Is.False, "a global temporary table other sessions fill");
        });
    }

    [Test]
    public void MoreStatementsThanTheLimit_KeepTheCostliestInOrder_AndIndexEveryOne()
    {
        // Statement i costs i, so the 20 costliest are the last 20.
        var count = ShowplanSummary.MaxStatements + 5;
        var summary = Summary(string.Concat(Enumerable.Range(1, count).Select(i => Scan($"SELECT {i}", i))));
        var shown = summary.GetProperty("statements").EnumerateArray().Select(s => s.GetProperty("statement_number").GetInt32());
        var index = summary.GetProperty("statement_index").EnumerateArray().ToList();
        var columns = summary.GetProperty("statement_index_columns").EnumerateArray().Select(c => c.GetString()).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(count));
            Assert.That(summary.GetProperty("statements_shown").GetInt32(), Is.EqualTo(ShowplanSummary.MaxStatements));
            Assert.That(summary.GetProperty("statements_truncated").GetBoolean(), Is.True);
            Assert.That(shown, Is.EqualTo(Enumerable.Range(6, ShowplanSummary.MaxStatements)));
            Assert.That(index, Has.Count.EqualTo(count));
            Assert.That(index[0][columns.IndexOf("statement_text")].GetString(), Is.EqualTo("SELECT 1"));
            Assert.That(index[^1][columns.IndexOf("statement_number")].GetInt32(), Is.EqualTo(count));
        });
    }

    [Test]
    public void StatementAskedForByNumber_ComesAlone()
    {
        var summary = Summary([Showplan(Scan("SELECT 1", 1) + Scan("SELECT 2", 2) + Scan("SELECT 3", 3))], statement: 2);
        var statements = summary.GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(summary.GetProperty("statement_count").GetInt32(), Is.EqualTo(3));
            Assert.That(summary.GetProperty("statement").GetInt32(), Is.EqualTo(2));
            Assert.That(summary.GetProperty("statements_truncated").GetBoolean(), Is.False);
            Assert.That(statements.Single().GetProperty("statement_text").GetString(), Is.EqualTo("SELECT 2"));
        });
    }

    [Test]
    public void StatementPastTheLast_IsRefused()
    {
        var ex = Assert.Throws<ToolInputException>(() => ShowplanSummary.Summarize([Showplan(Scan("SELECT 1", 1))], 40, 2));

        Assert.That(ex!.Message, Is.EqualTo("'statement' is 2, and the plan holds 1 statements."));
    }

    [Test]
    public void SeveralPlanDocuments_AreNumberedAcrossThem()
    {
        var statements = Summary([Showplan(Scan("SELECT 1", 1)), Showplan(Scan("SELECT 2", 1))], statement: 0)
            .GetProperty("statements").EnumerateArray().ToList();

        Assert.That(statements.Select(s => s.GetProperty("statement_text").GetString()), Is.EqualTo(new[] { "SELECT 1", "SELECT 2" }));
    }

    [Test]
    public void StatisticsUpdatedSince_FindsTheOnesUpdatedFromTheMomentTheCompilationBegan()
    {
        // The plan writes the hundredth of a second, cut: a statistic updated at 10.177 reads 10.17.
        var plan = Showplan("""
            <StmtSimple StatementText="SELECT 1" StatementType="SELECT">
              <QueryPlan>
                <OptimizerStatsUsage>
                  <StatisticsInfo Schema="[dbo]" Table="[T]" Statistics="[Before]" LastUpdate="2026-11-30T21:48:10.16" />
                  <StatisticsInfo Schema="[dbo]" Table="[T]" Statistics="[During]" LastUpdate="2026-11-30T21:48:10.17" />
                  <StatisticsInfo Schema="[dbo]" Table="[T]" Statistics="[After]" LastUpdate="2026-11-30T21:48:11.00" />
                </OptimizerStatsUsage>
              </QueryPlan>
            </StmtSimple>
            """);

        var changed = ShowplanSummary.StatisticsUpdatedSince([plan], new DateTime(2026, 11, 30, 21, 48, 10, 175));

        Assert.That(changed, Is.EqualTo(new[] { "[dbo].[T].[After]", "[dbo].[T].[During]" }));
    }

    [Test]
    public void CursorOperation_IsCostedFromItsPlan_AsItsStatementCarriesNoCost()
    {
        // ItemScan costs 0.125; with the 0.375 of the SELECT, the cursor's population is a quarter of the whole.
        var statements = Summary($"""
            <StmtCursor StatementText="DECLARE c CURSOR FOR SELECT Id FROM dbo.Item" StatementType="DECLARE CURSOR">
              <CursorPlan CursorName="c" CursorActualType="Dynamic">
                <Operation OperationType="PopulateQuery"><QueryPlan>{ItemScan}</QueryPlan></Operation>
              </CursorPlan>
            </StmtCursor>
            {Scan("SELECT 1", 0.375)}
            """).GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements[0].GetProperty("estimated_cost").GetDouble(), Is.EqualTo(0.125));
            Assert.That(statements[0].GetProperty("cost_percent").GetDouble(), Is.EqualTo(25.0));
            Assert.That(statements[1].GetProperty("cost_percent").GetDouble(), Is.EqualTo(75.0));
        });
    }

    [TestCase("CREATE PROCEDURE dbo.P @a INT, @b AS DATE = '2026-01-01' WITH EXECUTE AS OWNER AS SELECT 1", "SELECT 1",
        TestName = "FirstStatement_OfAProcedure_LeavesOutItsHeader")]
    [TestCase("CREATE OR ALTER PROC dbo.P (@a INT) AS&#xa;IF EXISTS (SELECT 1)", "IF EXISTS (SELECT 1)",
        TestName = "FirstStatement_OfAProcedureCreatedOrAltered_LeavesOutItsHeader")]
    [TestCase("CREATE FUNCTION dbo.F (@a AS INT) RETURNS INT WITH EXECUTE AS CALLER AS BEGIN RETURN @a", "BEGIN RETURN @a",
        TestName = "FirstStatement_OfAFunction_LeavesOutItsHeader")]
    [TestCase("CREATE TABLE #t (a INT)", "CREATE TABLE #t (a INT)",
        TestName = "Statement_ThatCreatesATable_IsKeptWhole")]
    public void FirstStatementOfAModule_LeavesOutTheModulesHeader(string text, string expected) =>
        Assert.That(Summary(Scan(text, 1)).GetProperty("statements")[0].GetProperty("statement_text").GetString(),
            Is.EqualTo(expected));

    [Test]
    public void DispatcherOfACalledProcedure_StaysWithItsOwnStatement()
    {
        const string dispatcher = """
            <Dispatcher><ParameterSensitivePredicate LowBoundary="100" HighBoundary="1000">
              <Predicate><ScalarOperator ScalarString="[v]=[@v]" /></Predicate>
            </ParameterSensitivePredicate></Dispatcher>
            """;
        var statements = Summary($"""
            <StmtSimple StatementText="EXEC dbo.Inner @v" StatementType="EXECUTE PROC">
              <StoredProc ProcName="dbo.Inner"><Statements>
                <StmtSimple StatementText="SELECT Id FROM dbo.Item WHERE v = @v" StatementType="SELECT" StatementSubTreeCost="0.125">
                  {dispatcher}<QueryPlan>{ItemScan}</QueryPlan>
                </StmtSimple>
              </Statements></StoredProc>
            </StmtSimple>
            """).GetProperty("statements").EnumerateArray().ToList();

        Assert.Multiple(() =>
        {
            Assert.That(statements[0].TryGetProperty("parameter_sensitive_predicates", out _), Is.False, "the EXEC");
            Assert.That(statements[1].TryGetProperty("parameter_sensitive_predicates", out _), Is.True, "the statement it calls");
        });
    }

    [TestCase("true", true)]
    [TestCase("false", false)]
    public void FromPlanCache_ReadsWhatTheStatementsSay(string retrieved, bool expected) =>
        Assert.That(ShowplanSummary.FromPlanCache([Showplan(
                $"""<StmtSimple StatementText="SELECT 1" StatementType="SELECT" RetrievedFromCache="{retrieved}" />""")]),
            Is.EqualTo(expected));

    [TestCase("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" />", true)]
    [TestCase("<ShowPlanXML />", false)]
    [TestCase("1", false)]
    public void IsShowplan_TellsAPlanFromAnythingElse(string xml, bool expected) =>
        Assert.That(ShowplanSummary.IsShowplan(xml), Is.EqualTo(expected));

    #endregion
}
