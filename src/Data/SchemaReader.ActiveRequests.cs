// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// What runs in a database right now, and who blocks it: the requests of its sessions, with their waits, and the
/// chains of blocking up to the session that blocks without being blocked.
/// </summary>
/// <remarks>
/// <para>
/// Without VIEW SERVER STATE (VIEW SERVER PERFORMANCE STATE from SQL Server 2022), sys.dm_exec_requests and
/// sys.dm_exec_sessions show a login its own session alone, without an error: an answer that reads as "nothing
/// running". So the permission is checked first, and its absence is a failure that names the GRANT.
/// </para>
/// <para>
/// The head of a chain is often not in the database at all: a session that opened a transaction from another
/// database, or one that sits idle ('sleeping') with a transaction it never committed, holding its locks. Such a
/// session has no request, so what it runs is unknown; the last batch it sent (sys.dm_exec_connections) and when its
/// transaction began are what can be said of it.
/// </para>
/// <para>
/// A request's own blocking_session_id names one session; a parallel request can have tasks blocked by others, which
/// sys.dm_os_waiting_tasks shows with the resource each waits on. Both are read. The blocking_session_id values below
/// zero are SQL Server's for blockers it cannot name.
/// </para>
/// <para>
/// A lock wait is named by what the waiting task's resource_description (sys.dm_os_waiting_tasks) says it is on: a
/// partition (hobtid, or associatedObjectId for a page or a row lock) or an object, which this database's catalog names,
/// with the index. That covers a parallel request, whose own wait is on its workers while one of them waits on the lock
/// (its wait is task_wait_type), and optimized locking (SQL Server 2025, and Azure SQL Database), under which a writer
/// waits on the transaction that holds the row: the wait types are LCK_M_S_XACT_MODIFY, LCK_M_S_XACT_READ and
/// LCK_M_S_XACT, wait_resource reads "XACT: 5:12771:0 KEY: 5:72057594046840832 (8194443284a0)", and the description
/// gives the row's resource after "UnderlyingResource" (measured on SQL Server 2025, with and without RCSI).
/// wait_resource is read where the description names nothing. A page, which is all a latch wait or, under optimized
/// locking, a heap row's description gives, is named from SQL Server 2019 by sys.dm_db_page_info; that function latches
/// the page, so it gets a few seconds and no more.
/// </para>
/// <para>
/// From SQL Server 2022 a request can run a variant of a module's statement (parameter sensitive plan optimization):
/// its batch is the variant's, with no objectid, and the module is the ObjectID in the PLAN PER VALUE hint that ends it.
/// </para>
/// </remarks>
public sealed partial class SchemaReader
{
    private const int MaxActiveRequests = 200;

    /// <summary>How long the page lookup may wait for a latch on the page it reads.</summary>
    private const int PageLookupTimeoutSeconds = 5;

    private const string IdleBlockerNote =
        "A blocker with status 'sleeping' runs nothing: it holds the locks of a transaction it opened and has not "
        + "committed or rolled back, often an application that left it open. last_batch_text is the last batch it sent, "
        + "which need not be the one that took the locks; transaction_begin_time says how long the transaction is open.";

    private const string RequestTimesNote =
        "start_time, transaction_begin_time and the last_request times are in the server's local time; server_time gives "
        + "its offset.";

    private static readonly Regex WaitResourcePattern = new(
        @"^\s*(?:(?<kind>KEY|OBJECT|TAB|PAGE|RID|HOBT)\s*:\s*)?(?<db>\d+):(?<a>\d+)(?::(?<b>\d+))?",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The transaction a writer waits on under optimized locking, which wait_resource writes before the row's resource.</summary>
    private static readonly Regex TransactionLockPattern = new(
        @"^\s*XACT\s*:\s*\d+:\d+:\d+\s+", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The kind of lock a task's resource_description starts with, for the kinds that name a partition, a page or an object.</summary>
    private static readonly Regex LockKindPattern = new(
        @"^\s*(?<kind>keylock|hobtlock|pagelock|ridlock|objectlock)\b", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex LockFieldPattern = new(
        @"\b(?<name>hobtid|dbid|objid|fileid|pageid|associatedObjectId)=(?<value>\d+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A lock or latch resource, read as far as naming what it is on allows.</summary>
    /// <param name="Kind">KEY, OBJECT, PAGE, RID or HOBT; TAB, the older name, reads as OBJECT, and a bare page reads as PAGE.</param>
    /// <param name="HobtId">The partition of a KEY or HOBT, and of a PAGE or RID lock whose task's description names it.</param>
    /// <param name="ObjectId">The object of an OBJECT lock.</param>
    /// <param name="FileId">The file of a PAGE or RID.</param>
    /// <param name="PageId">The page of a PAGE or RID.</param>
    internal sealed record WaitResource(
        string Kind, int DatabaseId, long? HobtId, int? ObjectId, int? FileId = null, long? PageId = null)
    {
        /// <summary>Whether a database's catalog names it, by its partition or its object.</summary>
        public bool InCatalog => HobtId is not null || ObjectId is not null;

        /// <summary>Whether it is on a page that sys.dm_db_page_info can read.</summary>
        public bool OnPage => FileId is not null && PageId is not null;

        /// <summary>
        /// The resource of "KEY: 5:72057594044284928 (afe9b5dc1b8a)", "OBJECT: 5:245575913:0", "PAGE: 5:1:104",
        /// "RID: 5:1:104:3", "HOBT: 5:72057594044284928" or "2:1:3", the form of a page latch, also after the
        /// "XACT: 5:12771:0 " that optimized locking writes before the row's resource; null for every other, such as
        /// METADATA or APPLICATION.
        /// </summary>
        public static WaitResource? Parse(string? text)
        {
            if (string.IsNullOrWhiteSpace(text)) return null;
            var transaction = TransactionLockPattern.Match(text);
            var match = WaitResourcePattern.Match(transaction.Success ? text[transaction.Length..] : text);
            if (!match.Success || !int.TryParse(match.Groups["db"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var db))
                return null;

            var kind = match.Groups["kind"].Success ? match.Groups["kind"].Value : "PAGE";
            var a = match.Groups["a"].Value;
            var b = match.Groups["b"].Value;
            return kind switch
            {
                "KEY" or "HOBT" when long.TryParse(a, NumberStyles.None, CultureInfo.InvariantCulture, out var hobt) =>
                    new WaitResource(kind, db, hobt, null),
                "OBJECT" or "TAB" when int.TryParse(a, NumberStyles.None, CultureInfo.InvariantCulture, out var id) =>
                    new WaitResource("OBJECT", db, null, id),
                "PAGE" or "RID" when int.TryParse(a, NumberStyles.None, CultureInfo.InvariantCulture, out var file)
                                     && long.TryParse(b, NumberStyles.None, CultureInfo.InvariantCulture, out var page) =>
                    new WaitResource(kind, db, null, null, file, page),
                _ => null
            };
        }

        /// <summary>
        /// The resource of a lock wait as a waiting task's resource_description gives it:
        /// "keylock hobtid=72057594046840832 dbid=5 id=lock1c143889580 mode=X associatedObjectId=72057594046840832",
        /// "pagelock fileid=1 pageid=440 dbid=5 subresource=FULL id=lock... mode=IX associatedObjectId=...",
        /// "ridlock fileid=1 pageid=11072 dbid=5 id=lock... mode=X associatedObjectId=...",
        /// "objectlock lockPartition=0 objid=245575913 subresource=FULL dbid=5 id=lock... mode=X associatedObjectId=...",
        /// and under optimized locking "xactlock xdesIdLow=12771 xdesIdHigh=0 dbid=5 id=lock... mode=X UnderlyingResource
        /// keylock hobtid=72057594046840832 dbid=5", whose row's resource, after UnderlyingResource, carries no
        /// associatedObjectId. Null for a description of any other wait, such as a latch's or an exchange's.
        /// </summary>
        public static WaitResource? FromDescription(string? description)
        {
            if (string.IsNullOrWhiteSpace(description)) return null;
            const string underlying = "UnderlyingResource";
            var at = description.IndexOf(underlying, StringComparison.Ordinal);
            var text = at >= 0 ? description[(at + underlying.Length)..] : description;

            var kind = LockKindPattern.Match(text);
            if (!kind.Success) return null;
            var fields = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (Match field in LockFieldPattern.Matches(text))
                fields.TryAdd(field.Groups["name"].Value, field.Groups["value"].Value);

            long? Long(string name) =>
                fields.TryGetValue(name, out var v) && long.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;
            int? Int(string name) =>
                fields.TryGetValue(name, out var v) && int.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;

            if (Int("dbid") is not { } db) return null;
            return kind.Groups["kind"].Value switch
            {
                "keylock" => new WaitResource("KEY", db, Long("hobtid") ?? Long("associatedObjectId"), null),
                "hobtlock" => new WaitResource("HOBT", db, Long("hobtid") ?? Long("associatedObjectId"), null),
                "pagelock" => new WaitResource("PAGE", db, Long("associatedObjectId"), null, Int("fileid"), Long("pageid")),
                "ridlock" => new WaitResource("RID", db, Long("associatedObjectId"), null, Int("fileid"), Long("pageid")),
                _ => new WaitResource("OBJECT", db, null, Int("objid") ?? Int("associatedObjectId"))
            };
        }
    }

    /// <summary>A chain of blocking: the session at its head and the sessions it blocks, directly or through others.</summary>
    /// <param name="Head">The head's session id; below zero for a blocker SQL Server cannot name, the lowest id of the
    /// cycle for a deadlock.</param>
    /// <param name="Blocked">The sessions, among those asked about, whose chain leads to the head.</param>
    internal sealed record BlockingChain(int Head, List<int> Blocked, bool Deadlock);

    /// <summary>
    /// Follows each of <paramref name="sessions"/> up through <paramref name="blockerOf"/> to the session that blocks
    /// without being blocked, and returns the chains, the head of each session, and every session met on the way.
    /// </summary>
    /// <param name="blockerOf">Each blocked session and the one blocking it, as SQL Server names it.</param>
    internal static (List<BlockingChain> Chains, Dictionary<int, int> HeadOf, HashSet<int> Members) BuildBlockingChains(
        IReadOnlyDictionary<int, int> blockerOf, IEnumerable<int> sessions)
    {
        var headOf = new Dictionary<int, int>();
        var members = new HashSet<int>();
        var deadlocks = new HashSet<int>();

        foreach (var session in sessions)
        {
            if (!blockerOf.TryGetValue(session, out var current)) continue;

            var path = new List<int> { session };
            while (current > 0 && !path.Contains(current) && blockerOf.TryGetValue(current, out var next))
            {
                path.Add(current);
                current = next;
            }

            int head;
            if (current > 0 && path.Contains(current))
            {
                // Each waits on the next and the last on the first: a deadlock, which SQL Server's monitor ends by
                // rolling one of them back.
                var cycle = path.Skip(path.IndexOf(current)).ToList();
                head = cycle.Min();
                deadlocks.Add(head);
                members.UnionWith(cycle);
            }
            else
            {
                head = current;
                if (head > 0) members.Add(head);
            }

            headOf[session] = head;
            members.UnionWith(path.Skip(1));
        }

        var chains = headOf.GroupBy(kv => kv.Value)
            .Select(g => new BlockingChain(g.Key, g.Select(kv => kv.Key).Order().ToList(), deadlocks.Contains(g.Key)))
            .OrderByDescending(c => c.Blocked.Count).ThenBy(c => c.Head)
            .ToList();
        return (chains, headOf, members);
    }

    /// <summary>What SQL Server means by a blocking_session_id below zero.</summary>
    internal static string? UnnamedBlocker(int sessionId) => sessionId switch
    {
        -2 => "an orphaned distributed transaction",
        -3 => "a deferred recovery transaction",
        -4 => "a latch owner SQL Server could not tell at that moment, as the latch was changing state",
        -5 => "a latch owner SQL Server does not track, as for a shared latch",
        < 0 => "a blocker SQL Server does not name",
        _ => null
    };

    private static string? IsolationLevel(object? value) => value is null
        ? null
        : Convert.ToInt32(value, CultureInfo.InvariantCulture) switch
        {
            1 => "read uncommitted",
            2 => "read committed",
            3 => "repeatable read",
            4 => "serializable",
            5 => "snapshot",
            _ => "unspecified"
        };

    /// <summary>A request as read from sys.dm_exec_requests, with what the answer shows of it.</summary>
    private sealed record ActiveRequest(int SessionId, int BlockingSessionId, long ElapsedMs, Dictionary<string, object?> Fields);

    public string GetActiveRequests(int top)
    {
        CheckRange(top, 1, MaxActiveRequests, "top", 50);

        using var conn = OpenConnection();
        var access = ReadServerStateAccess(conn);
        if (!access.Granted)
            throw MissingServerState(access, "Listing the requests of other sessions",
                "without it SQL Server shows a login its own session alone, without an error, which would read as nothing running");

        var unavailable = new List<UnavailableSection>();
        var hasPageInfo = ReadStrings(conn, DiagnosticMarker + """

            SELECT N'dm_db_page_info' WHERE OBJECT_ID('sys.dm_db_page_info') IS NOT NULL;
            """).Count > 0;

        string serverTime;
        int databaseId;
        string databaseName;
        var requests = new List<ActiveRequest>();
        using (var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT CONVERT(varchar(40), SYSDATETIMEOFFSET(), 126), DB_ID(), DB_NAME();
            SELECT r.session_id, r.request_id, r.status, r.command, r.start_time, r.total_elapsed_time, r.cpu_time,
                   r.logical_reads, r.reads, r.writes, r.row_count,
                   r.wait_type, r.wait_time, r.wait_resource, r.last_wait_type, r.blocking_session_id,
                   r.open_transaction_count, r.transaction_isolation_level, r.dop, r.parallel_worker_count,
                   r.granted_query_memory, r.percent_complete,
                   CONVERT(varchar(18), r.query_hash, 1), CONVERT(varchar(18), r.query_plan_hash, 1),
                   CONVERT(varchar(130), r.plan_handle, 1), r.statement_start_offset, r.statement_end_offset,
                   m.objectid, OBJECT_SCHEMA_NAME(m.objectid, m.dbid), OBJECT_NAME(m.objectid, m.dbid),
                   LEFT(t.stmt, {ListedTextLength}), LEN(t.stmt),
                   s.login_name, s.host_name, s.program_name, pv.variant_id
            FROM sys.dm_exec_requests r
            JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id
            OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) st
            OUTER APPLY ({StatementTextSql("r", "st")}) t
            OUTER APPLY ({PlanPerValueSql("t.stmt")}) pv
            CROSS APPLY (SELECT COALESCE(st.objectid, pv.object_id) AS objectid, COALESCE(st.dbid, r.database_id) AS dbid) m
            WHERE r.database_id = DB_ID()
              AND r.session_id <> @@SPID
              AND s.is_user_process = 1
            ORDER BY r.total_elapsed_time DESC, r.session_id, r.request_id;
            """))
        using (var reader = cmd.ExecuteReader())
        {
            reader.Read();
            serverTime = reader.GetString(0);
            databaseId = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
            databaseName = reader.GetString(2);
            reader.NextResult();
            while (reader.Read())
            {
                object? Value(int i) => reader.IsDBNull(i) ? null : reader.GetValue(i);
                var sessionId = Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture);
                var requestId = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
                var blocking = reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15), CultureInfo.InvariantCulture);
                var elapsed = reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture);
                var percent = reader.IsDBNull(21) ? 0 : Convert.ToDouble(reader.GetValue(21), CultureInfo.InvariantCulture);
                var memoryPages = reader.IsDBNull(20) ? (long?)null : Convert.ToInt64(reader.GetValue(20), CultureInfo.InvariantCulture);

                requests.Add(new ActiveRequest(sessionId, blocking == sessionId ? 0 : blocking, elapsed, new Dictionary<string, object?>
                {
                    ["session_id"] = sessionId,
                    ["request_id"] = requestId == 0 ? null : requestId,
                    ["status"] = Value(2),
                    ["command"] = Value(3),
                    ["object"] = QualifiedName(reader, 28, 29),
                    ["object_id"] = ModuleId(reader, 27),
                    ["query_variant_id"] = Value(35),
                    ["statement_text"] = Value(30),
                    ["statement_text_length"] = Value(31),
                    ["start_time"] = Value(4),
                    ["elapsed_ms"] = elapsed,
                    ["cpu_ms"] = Value(6),
                    ["logical_reads"] = Value(7),
                    ["physical_reads"] = Value(8),
                    ["writes"] = Value(9),
                    ["row_count"] = Value(10),
                    ["wait_type"] = Value(11),
                    ["wait_ms"] = reader.IsDBNull(11) ? null : Value(12),
                    ["wait_resource"] = reader.IsDBNull(13) || reader.GetString(13).Trim().Length == 0 ? null : reader.GetString(13).Trim(),
                    ["last_wait_type"] = Value(14),
                    ["blocking_session_id"] = blocking == 0 || blocking == sessionId ? null : blocking,
                    ["open_transaction_count"] = Value(16),
                    ["isolation_level"] = IsolationLevel(Value(17)),
                    ["dop"] = Value(18),
                    ["parallel_worker_count"] = Value(19),
                    ["granted_memory_kb"] = memoryPages is null ? null : memoryPages * 8,
                    ["percent_complete"] = percent > 0 ? Math.Round(percent, 2) : null,
                    ["query_hash"] = Value(22),
                    ["query_plan_hash"] = Value(23),
                    ["plan_handle"] = Value(24),
                    ["statement_start_offset"] = reader.IsDBNull(24) ? null : Value(25),
                    ["statement_end_offset"] = reader.IsDBNull(24) ? null : Value(26),
                    ["login_name"] = Value(32),
                    ["host_name"] = Value(33),
                    ["program_name"] = Value(34)
                }));
            }
        }

        // Who blocks whom, over the whole server: a chain can leave the database. A parallel request's tasks can be
        // blocked by sessions its own blocking_session_id does not name.
        var waits = TrySection(conn, "waiting_tasks", unavailable, () => ReadWaitingTasks(conn));
        var blockerOf = ReadBlockingEdges(conn);
        if (waits is not null)
            foreach (var wait in waits.Where(w => w.BlockingSessionId is { } b && b != w.SessionId))
                blockerOf.TryAdd(wait.SessionId, wait.BlockingSessionId!.Value);

        foreach (var request in requests)
        {
            if (request.BlockingSessionId == 0 && blockerOf.TryGetValue(request.SessionId, out var taskBlocker))
                request.Fields["blocking_session_id"] = taskBlocker;
            var described = waits?.Where(w => w.SessionId == request.SessionId)
                .OrderByDescending(w => w.BlockingSessionId is { } b && b != w.SessionId)
                .ThenByDescending(w => w.WaitMs)
                .FirstOrDefault();
            if (described?.ResourceDescription is { Length: > 0 } description)
                request.Fields["wait_resource_description"] = description;
            // A parallel request waits on its workers while one of them waits on another session: that worker's wait.
            if (described?.WaitType is { Length: > 0 } taskWait && taskWait != request.Fields["wait_type"] as string)
                request.Fields["task_wait_type"] = taskWait;
        }

        var (chains, headOf, members) = BuildBlockingChains(blockerOf, requests.Select(r => r.SessionId).Distinct());
        var shown = requests.Take(top).ToList();
        foreach (var request in shown)
            if (headOf.TryGetValue(request.SessionId, out var head)) request.Fields["head_blocker_session_id"] = head;

        var shownSessions = shown.Select(r => r.SessionId).ToHashSet();
        var blockerIds = members.Where(id => id > 0 && !shownSessions.Contains(id)).Order().ToList();
        // A blocker can be in another database, whose state this call does not control: one in transition fails the
        // read of its text (error 952), which costs the blockers' details and not the rest.
        List<Dictionary<string, object?>> blockers = blockerIds.Count == 0
            ? []
            : TrySection(conn, "blockers", unavailable, () => ReadBlockers(conn, blockerIds, unavailable)) ?? [];

        // When each session's oldest open transaction began, for the requests shown and the blockers alike.
        var transactionSessions = shownSessions.Concat(blockerIds).Distinct().ToList();
        if (transactionSessions.Count > 0
            && TrySection(conn, "transactions", unavailable, () => ReadTransactionStarts(conn, transactionSessions)) is { } starts)
        {
            foreach (var request in shown)
                if (starts.TryGetValue(request.SessionId, out var begun)) request.Fields["transaction_begin_time"] = begun;
            foreach (var blocker in blockers)
                if (starts.TryGetValue((int)blocker["session_id"]!, out var begun)) blocker["transaction_begin_time"] = begun;
        }

        NameWaitResources(conn, databaseId, shown, hasPageInfo, unavailable);

        static long WaitMs(ActiveRequest request) =>
            request.Fields.TryGetValue("wait_ms", out var wait) && wait is not null ? Convert.ToInt64(wait, CultureInfo.InvariantCulture) : 0;

        var notes = new List<string> { RequestTimesNote };
        if (blockers.Any(b => b.ContainsKey("last_batch_text") || (b.TryGetValue("status", out var status) && status as string == "sleeping")))
            notes.Add(IdleBlockerNote);
        if (requests.Count > shown.Count)
            notes.Add($"Only the {shown.Count} longest-running of {requests.Count} requests are listed; the blocking chains "
                      + "cover them all, and the blockers not listed are under 'blockers'.");

        var result = new Dictionary<string, object?>
        {
            ["server_time"] = serverTime,
            ["database"] = databaseName,
            ["request_count"] = requests.Count,
            ["blocked_count"] = requests.Count(r => headOf.ContainsKey(r.SessionId)),
            ["requests_shown"] = shown.Count,
            ["truncated"] = requests.Count > shown.Count,
            ["requests"] = shown.Select(r => Compact(r.Fields)).ToList(),
            ["blocking_chains"] = chains.Select(c => Compact(new Dictionary<string, object?>
            {
                ["head_session_id"] = c.Head,
                ["head"] = c.Deadlock
                    ? "a deadlock: each session waits on the next and the last on the first, until SQL Server's deadlock "
                      + "monitor rolls one back"
                    : UnnamedBlocker(c.Head),
                ["head_in_requests"] = c.Head > 0 ? shownSessions.Contains(c.Head) : null,
                ["blocked_session_ids"] = c.Blocked,
                ["longest_wait_ms"] = requests.Where(r => c.Blocked.Contains(r.SessionId)).Select(WaitMs).DefaultIfEmpty(0).Max()
            })).ToList(),
            ["blockers"] = blockers.Select(Compact).ToList(),
            ["notes"] = notes
        };
        if (unavailable.Count > 0)
        {
            var visibility = Visibility(UnavailableNotes(unavailable, ServerStateSectionNote), unavailable.Any(u => u.Denied));
            visibility["unavailable"] = unavailable;
            result["visibility"] = visibility;
        }

        return JsonSerializer.Serialize(result);
    }

    /// <summary>A task waiting, as sys.dm_os_waiting_tasks shows it.</summary>
    private sealed record WaitingTask(int SessionId, int? BlockingSessionId, long WaitMs, string? ResourceDescription, string? WaitType);

    private List<WaitingTask> ReadWaitingTasks(SqlConnection conn)
    {
        using var cmd = CreateDiagnosticCommand(conn, """
            SELECT wt.session_id, wt.blocking_session_id, wt.wait_duration_ms, wt.resource_description, wt.wait_type
            FROM sys.dm_os_waiting_tasks wt
            WHERE wt.session_id IS NOT NULL;
            """);
        var tasks = new List<WaitingTask>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            tasks.Add(new WaitingTask(
                Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4)));
        return tasks;
    }

    /// <summary>Each blocked request on the server, by its session, and the session SQL Server says blocks it.</summary>
    private Dictionary<int, int> ReadBlockingEdges(SqlConnection conn)
    {
        using var cmd = CreateDiagnosticCommand(conn, """
            SELECT r.session_id, r.blocking_session_id
            FROM sys.dm_exec_requests r
            WHERE r.blocking_session_id <> 0 AND r.blocking_session_id <> r.session_id
            ORDER BY r.session_id, r.request_id;
            """);
        var edges = new Dictionary<int, int>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            edges.TryAdd(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
        return edges;
    }

    /// <summary>
    /// The sessions on a chain that the list does not show: the head and whoever stands between, wherever they are,
    /// with what they run, or the last batch they sent when they run nothing. A session that ended since is left out.
    /// </summary>
    private List<Dictionary<string, object?>> ReadBlockers(SqlConnection conn, List<int> sessionIds, List<UnavailableSection> unavailable)
    {
        var ids = string.Join(", ", sessionIds.Select(id => id.ToString(CultureInfo.InvariantCulture)));
        var blockers = new List<Dictionary<string, object?>>();
        using (var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT s.session_id, s.is_user_process, s.status, DB_NAME(s.database_id), s.login_name, s.host_name, s.program_name,
                   s.open_transaction_count, s.last_request_start_time, s.last_request_end_time,
                   r.status, r.command, r.start_time, r.total_elapsed_time, r.wait_type, r.wait_time, r.wait_resource,
                   r.blocking_session_id,
                   OBJECT_SCHEMA_NAME(st.objectid, st.dbid), OBJECT_NAME(st.objectid, st.dbid),
                   LEFT(t.stmt, {ListedTextLength}), LEN(t.stmt),
                   CONVERT(varchar(130), r.plan_handle, 1), r.statement_start_offset, r.statement_end_offset
            FROM sys.dm_exec_sessions s
            OUTER APPLY (SELECT TOP (1) * FROM sys.dm_exec_requests q WHERE q.session_id = s.session_id ORDER BY q.request_id) r
            OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) st
            OUTER APPLY ({StatementTextSql("r", "st")}) t
            WHERE s.session_id IN ({ids})
            ORDER BY s.session_id;
            """))
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                object? Value(int i) => reader.IsDBNull(i) ? null : reader.GetValue(i);
                var sessionId = Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture);
                var blocking = reader.IsDBNull(17) ? 0 : Convert.ToInt32(reader.GetValue(17), CultureInfo.InvariantCulture);
                var running = !reader.IsDBNull(11);
                blockers.Add(new Dictionary<string, object?>
                {
                    ["session_id"] = sessionId,
                    ["system_session"] = reader.GetBoolean(1) ? null : true,
                    ["status"] = Value(2),
                    ["database"] = Value(3),
                    ["login_name"] = Value(4),
                    ["host_name"] = Value(5),
                    ["program_name"] = Value(6),
                    ["open_transaction_count"] = Value(7),
                    ["last_request_start_time"] = Value(8),
                    ["last_request_end_time"] = Value(9),
                    ["request_status"] = Value(10),
                    ["command"] = Value(11),
                    ["start_time"] = Value(12),
                    ["elapsed_ms"] = Value(13),
                    ["wait_type"] = Value(14),
                    ["wait_ms"] = reader.IsDBNull(14) ? null : Value(15),
                    ["wait_resource"] = reader.IsDBNull(16) || reader.GetString(16).Trim().Length == 0 ? null : reader.GetString(16).Trim(),
                    ["blocking_session_id"] = blocking == 0 || blocking == sessionId ? null : blocking,
                    ["object"] = running ? QualifiedName(reader, 18, 19) : null,
                    ["statement_text"] = running ? Value(20) : null,
                    ["statement_text_length"] = running ? Value(21) : null,
                    ["plan_handle"] = running ? Value(22) : null,
                    ["statement_start_offset"] = running && !reader.IsDBNull(22) ? Value(23) : null,
                    ["statement_end_offset"] = running && !reader.IsDBNull(22) ? Value(24) : null
                });
            }
        }

        // A session that runs nothing has no statement; the last batch it sent is the best clue to what holds the locks.
        var idle = blockers.Where(b => b["command"] is null).Select(b => (int)b["session_id"]!).ToList();
        if (idle.Count > 0
            && TrySection(conn, "last_batch_text", unavailable, () => ReadLastBatches(conn, idle)) is { } batches)
            foreach (var blocker in blockers)
                if (batches.TryGetValue((int)blocker["session_id"]!, out var batch))
                {
                    blocker["last_batch_text"] = batch.Text;
                    blocker["last_batch_text_length"] = batch.Length;
                }

        return blockers;
    }

    private Dictionary<int, (string? Text, object? Length)> ReadLastBatches(SqlConnection conn, List<int> sessionIds)
    {
        var ids = string.Join(", ", sessionIds.Select(id => id.ToString(CultureInfo.InvariantCulture)));
        using var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT c.session_id, LEFT(t.text, {ListedTextLength}), LEN(t.text)
            FROM sys.dm_exec_connections c
            CROSS APPLY sys.dm_exec_sql_text(c.most_recent_sql_handle) t
            WHERE c.session_id IN ({ids}) AND c.parent_connection_id IS NULL;
            """);
        var batches = new Dictionary<int, (string? Text, object? Length)>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            batches.TryAdd(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                (reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetValue(2)));
        return batches;
    }

    /// <summary>When the oldest open transaction of each session began.</summary>
    private Dictionary<int, object> ReadTransactionStarts(SqlConnection conn, List<int> sessionIds)
    {
        var ids = string.Join(", ", sessionIds.Select(id => id.ToString(CultureInfo.InvariantCulture)));
        using var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT st.session_id, MIN(at.transaction_begin_time)
            FROM sys.dm_tran_session_transactions st
            JOIN sys.dm_tran_active_transactions at ON at.transaction_id = st.transaction_id
            WHERE st.session_id IN ({ids})
            GROUP BY st.session_id;
            """);
        var starts = new Dictionary<int, object>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            if (!reader.IsDBNull(1))
                starts[Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture)] = reader.GetValue(1);
        return starts;
    }

    /// <summary>
    /// Names the table and index each shown request waits on: by the partition or object of the lock, as the waiting
    /// task's description or wait_resource gives it, where that is in this database; otherwise, from SQL Server 2019, by
    /// the header of the page it is on, in any database. Best effort: a section SQL Server refuses leaves the resource
    /// as SQL Server wrote it.
    /// </summary>
    private void NameWaitResources(
        SqlConnection conn, int databaseId, List<ActiveRequest> shown, bool hasPageInfo, List<UnavailableSection> unavailable)
    {
        WaitResource? Resolve(ActiveRequest request)
        {
            var candidates = new[]
            {
                WaitResource.FromDescription(request.Fields.GetValueOrDefault("wait_resource_description") as string),
                WaitResource.Parse(request.Fields.GetValueOrDefault("wait_resource") as string)
            };
            return candidates.FirstOrDefault(c => c is { InCatalog: true } && c.DatabaseId == databaseId)
                   ?? candidates.FirstOrDefault(c => c is { OnPage: true });
        }

        var resolved = shown.Select(r => (Request: r, Resource: Resolve(r))).Where(x => x.Resource is not null).ToList();
        var cataloged = resolved.Where(x => x.Resource!.InCatalog && x.Resource.DatabaseId == databaseId).ToList();
        var hobts = cataloged.Where(x => x.Resource!.HobtId is not null).Select(x => x.Resource!.HobtId!.Value).Distinct().ToList();
        var objects = cataloged.Where(x => x.Resource!.HobtId is null).Select(x => x.Resource!.ObjectId!.Value).Distinct().ToList();
        if (hobts.Count > 0 || objects.Count > 0)
        {
            var names = TrySection(conn, "wait_objects", unavailable, () => ReadResourceNames(conn, hobts, objects));
            if (names is not null)
                foreach (var (request, resource) in cataloged)
                {
                    var key = resource!.HobtId is { } hobt ? ("H", hobt) : ("O", (long)resource.ObjectId!.Value);
                    if (!names.TryGetValue(key, out var name)) continue;
                    request.Fields["wait_object"] = name.Object;
                    if (name.Index is not null) request.Fields["wait_index"] = name.Index;
                }
        }

        var pageWaits = resolved.Where(x => !(x.Resource!.InCatalog && x.Resource.DatabaseId == databaseId)).ToList();
        if (!hasPageInfo || pageWaits.Count == 0) return;

        var pages = TrySection(conn, "wait_pages", unavailable,
            () => ReadPageObjects(conn, pageWaits.Select(x => (x.Request.SessionId, x.Resource!)).ToList()));
        if (pages is null) return;
        foreach (var request in shown)
            if (pages.TryGetValue(request.SessionId, out var page))
            {
                request.Fields["wait_object"] = page.Object;
                if (page.Index is not null) request.Fields["wait_index"] = page.Index;
                if (page.PageType is not null) request.Fields["wait_page_type"] = page.PageType;
            }
    }

    private Dictionary<(string Kind, long Id), (string? Object, string? Index)> ReadResourceNames(
        SqlConnection conn, List<long> hobts, List<int> objects)
    {
        var sql = new List<string>();
        if (hobts.Count > 0)
            sql.Add($"""
                SELECT 'H', p.hobt_id, OBJECT_SCHEMA_NAME(p.object_id), OBJECT_NAME(p.object_id), i.name
                FROM sys.partitions p
                LEFT JOIN sys.indexes i ON i.object_id = p.object_id AND i.index_id = p.index_id
                WHERE p.hobt_id IN ({string.Join(", ", hobts.Select(h => h.ToString(CultureInfo.InvariantCulture)))})
                """);
        if (objects.Count > 0)
            sql.Add($"""
                SELECT 'O', CAST(o.object_id AS bigint), OBJECT_SCHEMA_NAME(o.object_id), o.name, CAST(NULL AS sysname)
                FROM sys.objects o
                WHERE o.object_id IN ({string.Join(", ", objects.Select(o => o.ToString(CultureInfo.InvariantCulture)))})
                """);

        using var cmd = CreateDiagnosticCommand(conn, string.Join("\nUNION ALL\n", sql) + ";");
        var names = new Dictionary<(string Kind, long Id), (string? Object, string? Index)>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            names.TryAdd((reader.GetString(0), reader.GetInt64(1)),
                (QualifiedName(reader, 2, 3), reader.IsDBNull(4) ? null : reader.GetString(4)));
        return names;
    }

    /// <summary>
    /// The object, index and type of the page each session waits on, by sys.dm_db_page_info (SQL Server 2019 and later).
    /// The function latches the page it reads, which a page latch wait means someone holds, so it is given a few seconds
    /// rather than the command timeout. Its 'DETAILED' mode is the one that fills page_type_desc, which 'LIMITED'
    /// leaves NULL (measured on SQL Server 2025). The numbers in the batch are those parsed out of SQL Server's own
    /// text, as integers, never text from a caller.
    /// </summary>
    internal Dictionary<int, (string? Object, string? Index, string? PageType)> ReadPageObjects(
        SqlConnection conn, List<(int SessionId, WaitResource Resource)> waits)
    {
        var rows = string.Join(", ", waits.Where(w => w.Resource.OnPage).Select(w => string.Create(CultureInfo.InvariantCulture,
            $"({w.SessionId}, {w.Resource.DatabaseId}, {w.Resource.FileId}, {w.Resource.PageId})")));
        var pages = new Dictionary<int, (string? Object, string? Index, string? PageType)>();
        if (rows.Length == 0) return pages;

        using var cmd = CreateDiagnosticCommand(conn, $"""
            SELECT v.session_id, OBJECT_SCHEMA_NAME(pi.object_id, pi.database_id), OBJECT_NAME(pi.object_id, pi.database_id),
                   CASE WHEN pi.database_id = DB_ID()
                        THEN (SELECT i.name FROM sys.indexes i WHERE i.object_id = pi.object_id AND i.index_id = pi.index_id) END,
                   pi.page_type_desc
            FROM (VALUES {rows}) v (session_id, database_id, file_id, page_id)
            CROSS APPLY sys.dm_db_page_info(v.database_id, v.file_id, v.page_id, 'DETAILED') pi;
            """);
        cmd.CommandTimeout = PageLookupTimeoutSeconds;
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
            pages.TryAdd(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                (QualifiedName(reader, 1, 2), reader.IsDBNull(3) ? null : reader.GetString(3),
                 reader.IsDBNull(4) || reader.GetString(4).Length == 0 ? null : reader.GetString(4)));
        return pages;
    }

    /// <summary>Drops what SQL Server had no value for, so that each entry shows what applies to it.</summary>
    private static Dictionary<string, object?> Compact(Dictionary<string, object?> values)
    {
        foreach (var key in values.Where(kv => kv.Value is null).Select(kv => kv.Key).ToList())
            values.Remove(key);
        return values;
    }
}
