// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using Elekto.Mcp.Sql.Data;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// What find_cached_queries, get_active_requests and the plan_handle of get_query_plan_summary refuse before
/// connecting, how a wait resource is read, and how blocking chains are followed to their heads. No SQL Server is
/// involved: the reader cannot even connect.
/// </summary>
[TestFixture]
public class PlanCacheInputTests
{
    /// <summary>A plan handle as SQL Server 2019 and 2025 write one: 44 bytes.</summary>
    private const string Handle = "0x0600050074D4A10850A1DA6E2E02000001000000000000000000000000000000000000000000000000000000";

    /// <summary>A reader with nowhere to connect, so that reaching SQL Server shows as a failed connection.</summary>
    private static SchemaReader Unreachable() =>
        new(() => throw new InvalidOperationException("This reader must never connect."));

    #region plan_handle and offsets

    [TestCase(Handle, TestName = "PlanHandle_AsTheToolsWriteIt_IsRead")]
    [TestCase("0600050074D4A10850A1DA6E2E02000001000000000000000000000000000000000000000000000000000000", TestName = "PlanHandle_WithoutTheHexPrefix_IsRead")]
    [TestCase("0x0600050074d4a10850a1da6e2e02000001000000000000000000000000000000000000000000000000000000", TestName = "PlanHandle_InLowerCase_IsRead")]
    public void PlanHandle_IsRead(string text) =>
        Assert.That(SchemaReader.ParsePlanHandle(text), Has.Length.EqualTo(44));

    [TestCase("0x", TestName = "PlanHandle_PrefixAlone_IsRefused")]
    [TestCase("0x123", TestName = "PlanHandle_OddNumberOfDigits_IsRefused")]
    [TestCase("0xZZ", TestName = "PlanHandle_NotHexadecimal_IsRefused")]
    [TestCase("0x06 00", TestName = "PlanHandle_WithASpace_IsRefused")]
    [TestCase("0x06000500; DROP TABLE x", TestName = "PlanHandle_WithSqlInIt_IsRefused")]
    [TestCase("plan 7", TestName = "PlanHandle_ThatIsNotOne_IsRefused")]
    public void PlanHandle_IsRefused(string text)
    {
        var ex = Assert.Throws<ToolInputException>(() => SchemaReader.ParsePlanHandle(text));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("'plan_handle'"));
            Assert.That(ex.Example, Is.Not.Null);
        });
    }

    [Test]
    public void PlanHandle_LongerThanSixtyFourBytes_IsRefused() =>
        Assert.Throws<ToolInputException>(() => SchemaReader.ParsePlanHandle("0x" + new string('A', 130)));

    [TestCase(0, -1, TestName = "Offsets_WholeBatch_AreAccepted")]
    [TestCase(100, 198, TestName = "Offsets_OfOneStatement_AreAccepted")]
    [TestCase(204, 442, TestName = "Offsets_OfTheLastStatement_AreAccepted")]
    public void Offsets_AreAccepted(int start, int end) =>
        Assert.DoesNotThrow(() => SchemaReader.CheckStatementOffsets(start, end));

    [TestCase(-2, -1, TestName = "Offsets_NegativeStart_IsRefused")]
    [TestCase(1, 10, TestName = "Offsets_OddStart_IsRefused")]
    [TestCase(10, 10, TestName = "Offsets_EndAtTheStart_IsRefused")]
    [TestCase(10, 8, TestName = "Offsets_EndBeforeTheStart_IsRefused")]
    [TestCase(10, 13, TestName = "Offsets_OddEnd_IsRefused")]
    [TestCase(0, -2, TestName = "Offsets_EndBelowMinusOne_IsRefused")]
    // The plan cache gives the last statement its own end offset too; -1 with a start picks no statement.
    [TestCase(204, -1, TestName = "Offsets_AStartWithMinusOne_IsRefused")]
    public void Offsets_AreRefused(int start, int end) =>
        Assert.Throws<ToolInputException>(() => SchemaReader.CheckStatementOffsets(start, end));

    #endregion

    #region Before any connection

    [TestCase(0L, null, 0, -1, 0, 40, TestName = "PlanSummary_NeitherPlanIdNorHandle_IsRefused")]
    [TestCase(5L, Handle, 0, -1, 0, 40, TestName = "PlanSummary_BothPlanIdAndHandle_AreRefused")]
    [TestCase(-1L, null, 0, -1, 0, 40, TestName = "PlanSummary_NegativePlanId_IsRefused")]
    [TestCase(5L, null, 100, 198, 0, 40, TestName = "PlanSummary_OffsetsWithAPlanId_AreRefused")]
    [TestCase(0L, "0x12345", 0, -1, 0, 40, TestName = "PlanSummary_MalformedHandle_IsRefused")]
    [TestCase(0L, Handle, 3, -1, 0, 40, TestName = "PlanSummary_OddOffset_IsRefused")]
    [TestCase(0L, Handle, 0, -1, -1, 40, TestName = "PlanSummary_NegativeStatement_IsRefused")]
    [TestCase(0L, Handle, 0, -1, 0, 0, TestName = "PlanSummary_NoOperators_IsRefused")]
    public void PlanSummary_IsRefusedBeforeConnecting(
        long planId, string? planHandle, int start, int end, int statement, int maxOperators) =>
        Assert.Throws<ToolInputException>(() =>
            Unreachable().GetQueryPlanSummary(planId, planHandle, start, end, statement, maxOperators));

    [TestCase(5L, null, 0, -1, TestName = "PlanSummary_APlanId_GoesOnToConnect")]
    [TestCase(0L, Handle, 0, -1, TestName = "PlanSummary_AHandle_GoesOnToConnect")]
    [TestCase(0L, Handle, 100, 198, TestName = "PlanSummary_AHandleWithOffsets_GoesOnToConnect")]
    public void PlanSummary_WellFormedCall_GoesOnToConnect(long planId, string? planHandle, int start, int end) =>
        Assert.Throws<ConnectionFailedException>(() =>
            Unreachable().GetQueryPlanSummary(planId, planHandle, start, end, 0, 40));

    [TestCase(null, null, null, "bogus", 20, TestName = "CachedQueries_UnknownOrder_IsRefused")]
    [TestCase(null, null, "dbo", "duration", 20, TestName = "CachedQueries_SchemaWithoutObject_IsRefused")]
    [TestCase(null, "dbo.LoadPrices", null, "duration", 20, TestName = "CachedQueries_ObjectWithASchemaPrefix_IsRefused")]
    [TestCase(null, null, null, "duration", 0, TestName = "CachedQueries_TopZero_IsRefused")]
    [TestCase(null, null, null, "duration", 101, TestName = "CachedQueries_TopOverTheCeiling_IsRefused")]
    public void CachedQueries_AreRefusedBeforeConnecting(
        string? textPattern, string? objectName, string? schema, string orderBy, int top) =>
        Assert.Throws<ToolInputException>(() => Unreachable().FindCachedQueries(textPattern, objectName, schema, orderBy, top));

    [Test]
    public void CachedQueries_PatternLongerThanTheLimit_IsRefused() =>
        Assert.Throws<ToolInputException>(() =>
            Unreachable().FindCachedQueries(new string('x', 1001), null, null, "duration", 20));

    [TestCase("duration")]
    [TestCase("CPU")]
    [TestCase("logical_reads")]
    [TestCase("physical_reads")]
    [TestCase("executions")]
    [TestCase("avg_duration")]
    [TestCase("recompiles")]
    [TestCase("newest")]
    public void CachedQueries_EveryOrder_GoesOnToConnect(string orderBy) =>
        Assert.Throws<ConnectionFailedException>(() => Unreachable().FindCachedQueries("x", "LoadPrices", "Feeder", orderBy, 20));

    [TestCase(0)]
    [TestCase(201)]
    public void ActiveRequests_TopOutOfRange_IsRefused(int top) =>
        Assert.Throws<ToolInputException>(() => Unreachable().GetActiveRequests(top));

    [Test]
    public void ActiveRequests_WellFormedCall_GoesOnToConnect() =>
        Assert.Throws<ConnectionFailedException>(() => Unreachable().GetActiveRequests(50));

    #endregion

    #region The server permission

    [Test]
    public void ServerStateMissing_GivesTheGrantOfTheVersion()
    {
        var on2019 = SchemaReader.MissingServerState(new SchemaReader.ServerStateAccess(false, [], "reader", 15), "Reading the plan cache");
        var on2022 = SchemaReader.MissingServerState(new SchemaReader.ServerStateAccess(false, [], "reader", 16), "Reading the plan cache");

        Assert.Multiple(() =>
        {
            Assert.That(on2019.Message, Does.StartWith("Reading the plan cache needs VIEW SERVER STATE"));
            Assert.That(on2019.Hint, Does.Contain("USE master; GRANT VIEW SERVER STATE TO [reader];"));
            Assert.That(on2022.Hint, Does.Contain("GRANT VIEW SERVER PERFORMANCE STATE TO [reader];")
                .And.Contain("VIEW SERVER STATE implies it"));
        });
    }

    [Test]
    public void ServerStateDenied_NamesTheDeny_AndGivesNoGrant()
    {
        var access = new SchemaReader.ServerStateAccess(false, ["reader", "monitoring"], "reader", 16);
        var ex = SchemaReader.MissingServerState(access, "Listing the requests of other sessions", "without it SQL Server shows less");

        Assert.Multiple(() =>
        {
            Assert.That(access.Denied, Is.True);
            Assert.That(ex.Message, Does.Contain("denied to [reader], [monitoring]").And.EndWith("shows less."));
            Assert.That(ex.Hint, Does.Not.Contain("GRANT VIEW"));
        });
    }

    #endregion

    #region Wait resources

    [TestCase("KEY: 13:72057594047234048 (8194443284a0)", "KEY", 13, 72057594047234048L, null, null, null)]
    [TestCase("HOBT: 7:72057594043170816", "HOBT", 7, 72057594043170816L, null, null, null)]
    [TestCase("OBJECT: 13:1221579390:0", "OBJECT", 13, null, 1221579390, null, null)]
    [TestCase("TAB: 5:261575970:1", "OBJECT", 5, null, 261575970, null, null)]
    [TestCase("PAGE: 13:1:416 ", "PAGE", 13, null, null, 1, 416L)]
    [TestCase("RID: 5:1:104:3", "RID", 5, null, null, 1, 104L)]
    [TestCase("2:1:3", "PAGE", 2, null, null, 1, 3L)]
    // Optimized locking (SQL Server 2025): the transaction waited on, then the row's resource.
    [TestCase("XACT: 5:12771:0 KEY: 5:72057594046840832 (8194443284a0)", "KEY", 5, 72057594046840832L, null, null, null)]
    [TestCase("XACT: 13:12792:0 RID: 13:1:11688:6", "RID", 13, null, null, 1, 11688L)]
    public void WaitResource_IsRead(string text, string kind, int database, long? hobt, int? objectId, int? file, long? page)
    {
        var resource = SchemaReader.WaitResource.Parse(text);

        Assert.That(resource, Is.EqualTo(new SchemaReader.WaitResource(kind, database, hobt, objectId, file, page)));
    }

    /// <remarks>Each description as SQL Server 2025 wrote it for a lock wait, with and without optimized locking.</remarks>
    [TestCase("keylock hobtid=72057594046840832 dbid=5 id=lock1c14c02f600 mode=X associatedObjectId=72057594046840832",
        "KEY", 5, 72057594046840832L, null, null, null)]
    [TestCase("pagelock fileid=1 pageid=440 dbid=5 subresource=FULL id=lock1c2a0ddc500 mode=X associatedObjectId=72057594046840832",
        "PAGE", 5, 72057594046840832L, null, 1, 440L)]
    [TestCase("ridlock fileid=1 pageid=11072 dbid=5 id=lock1c2a5965c00 mode=X associatedObjectId=72057594046906368",
        "RID", 5, 72057594046906368L, null, 1, 11072L)]
    [TestCase("objectlock lockPartition=0 objid=1541580530 subresource=FULL dbid=5 id=lock1c119d04500 mode=X associatedObjectId=1541580530",
        "OBJECT", 5, null, 1541580530, null, null)]
    [TestCase("xactlock xdesIdLow=12771 xdesIdHigh=0 dbid=5 id=lock1c143889580 mode=X UnderlyingResource  keylock hobtid=72057594046840832 dbid=5",
        "KEY", 5, 72057594046840832L, null, null, null)]
    [TestCase("xactlock xdesIdLow=12792 xdesIdHigh=0 dbid=13 id=lock1c14cac4f80 mode=X UnderlyingResource  ridlock fileid=1 pageid=11688 dbid=13",
        "RID", 13, null, null, 1, 11688L)]
    public void WaitResource_IsReadFromATasksDescription(
        string description, string kind, int database, long? hobt, int? objectId, int? file, long? page)
    {
        var resource = SchemaReader.WaitResource.FromDescription(description);

        Assert.That(resource, Is.EqualTo(new SchemaReader.WaitResource(kind, database, hobt, objectId, file, page)));
    }

    [TestCase(null)]
    [TestCase("")]
    [TestCase("exchangeEvent id=Pipe1c38dbfee80 WaitType=e_waitPipeGetRow waiterType=Coordinator nodeId=1 tid=0 ownerActivity=sentData")]
    [TestCase("SyncPoint id=SyncPoint1c1195223e0 logicalOperatorType=Aggregate physicalOperatorType=Hash Match WaitType=HTBUILD_AGG")]
    [TestCase("5:1:440")]
    [TestCase("applicationlock hash=Elekto1a2b3c databasePrincipalId=0 dbid=5 id=lock1c1 mode=X")]
    [TestCase("keylock hobtid=72057594046840832 id=lock1c14c02f600 mode=X")]
    public void WaitResource_FromADescriptionOfNoLockOnATable_IsNull(string? description) =>
        Assert.That(SchemaReader.WaitResource.FromDescription(description), Is.Null);

    [TestCase(null)]
    [TestCase("")]
    [TestCase("METADATA: database_id = 13 SECURITY_CACHE($hash = 0x1:0x0)")]
    [TestCase("APPLICATION: 13:0:[lock]:(1a2b3c)")]
    [TestCase("XACT: 13:12345:0")]
    [TestCase("DATABASE: 13:0")]
    [TestCase("ALLOCATION_UNIT: 13:72057594047234048")]
    public void WaitResource_ThatNamesNoTable_IsLeftAsItIs(string? text) =>
        Assert.That(SchemaReader.WaitResource.Parse(text), Is.Null);

    #endregion

    #region Blocking chains

    [Test]
    public void Chain_IsFollowedToTheSessionThatIsNotBlocked()
    {
        // 86 waits on 84, which waits on 83, idle with a transaction open.
        var (chains, headOf, members) = SchemaReader.BuildBlockingChains(
            new Dictionary<int, int> { [84] = 83, [86] = 84 }, [84, 86, 90]);

        Assert.Multiple(() =>
        {
            Assert.That(chains, Has.Count.EqualTo(1));
            Assert.That(chains[0].Head, Is.EqualTo(83));
            Assert.That(chains[0].Blocked, Is.EqualTo(new[] { 84, 86 }));
            Assert.That(chains[0].Deadlock, Is.False);
            Assert.That(headOf.ContainsKey(90), Is.False, "90 is not blocked");
            Assert.That(members, Is.EquivalentTo(new[] { 83, 84 }));
        });
    }

    [Test]
    public void Chain_ThroughASessionNotAskedAbout_KeepsIt()
    {
        // 70 is in another database: not asked about, but on the way from 71 to 60.
        var (chains, _, members) = SchemaReader.BuildBlockingChains(
            new Dictionary<int, int> { [71] = 70, [70] = 60 }, [71]);

        Assert.Multiple(() =>
        {
            Assert.That(chains.Single().Head, Is.EqualTo(60));
            Assert.That(members, Is.EquivalentTo(new[] { 60, 70 }));
        });
    }

    [Test]
    public void Chains_OfTwoHeads_AreKeptApart_TheLongerFirst()
    {
        var (chains, _, _) = SchemaReader.BuildBlockingChains(
            new Dictionary<int, int> { [51] = 50, [52] = 50, [61] = 60 }, [51, 52, 61]);

        Assert.That(chains.Select(c => (c.Head, c.Blocked.Count)), Is.EqualTo(new[] { (50, 2), (60, 1) }));
    }

    [Test]
    public void Chain_HeadedByABlockerSqlServerCannotName_KeepsItsNumber()
    {
        var (chains, _, members) = SchemaReader.BuildBlockingChains(new Dictionary<int, int> { [55] = -2 }, [55]);

        Assert.Multiple(() =>
        {
            Assert.That(chains.Single().Head, Is.EqualTo(-2));
            Assert.That(members, Is.Empty);
            Assert.That(SchemaReader.UnnamedBlocker(-2), Does.Contain("orphaned distributed transaction"));
        });
    }

    [Test]
    public void Chain_ThroughALatchWaitWhoseOwnerIsUnknown_EndsAtTheLockHolder()
    {
        // 60 waits on 55's lock; 55 waits on a page read, whose latch owner SQL Server does not track (-5).
        var (chains, headOf, members) = SchemaReader.BuildBlockingChains(
            new Dictionary<int, int> { [60] = 55, [55] = -5 }, [55, 60]);

        Assert.Multiple(() =>
        {
            Assert.That(chains.Single().Head, Is.EqualTo(55));
            Assert.That(chains.Single().Blocked, Is.EqualTo(new[] { 60 }));
            Assert.That(headOf.ContainsKey(55), Is.False, "a latch wait whose owner is unknown blocks no one");
            Assert.That(members, Is.EquivalentTo(new[] { 55 }));
        });
    }

    [TestCase(-4)]
    [TestCase(-5)]
    public void LatchWait_WhoseOwnerSqlServerCannotName_IsNoBlocking(int blocker)
    {
        var (chains, headOf, _) = SchemaReader.BuildBlockingChains(new Dictionary<int, int> { [70] = blocker }, [70]);

        Assert.Multiple(() =>
        {
            Assert.That(chains, Is.Empty);
            Assert.That(headOf, Is.Empty);
            Assert.That(SchemaReader.IsBlocker(blocker), Is.False);
        });
    }

    [TestCase(51, true)]
    [TestCase(-2, true)]
    [TestCase(-3, true)]
    [TestCase(0, false)]
    public void Blocker_IsASessionOrATransactionSqlServerCannotTieToOne(int blocker, bool blocks) =>
        Assert.That(SchemaReader.IsBlocker(blocker), Is.EqualTo(blocks));

    [Test]
    public void Chain_ThatLoops_IsADeadlock()
    {
        var (chains, headOf, _) = SchemaReader.BuildBlockingChains(
            new Dictionary<int, int> { [61] = 62, [62] = 61, [63] = 61 }, [61, 62, 63]);

        Assert.Multiple(() =>
        {
            Assert.That(chains.Single().Deadlock, Is.True);
            Assert.That(chains.Single().Head, Is.EqualTo(61), "the lowest session of the cycle");
            Assert.That(headOf.Values.Distinct(), Is.EqualTo(new[] { 61 }));
        });
    }

    #endregion
}
