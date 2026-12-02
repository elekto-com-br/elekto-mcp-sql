// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// get_active_requests against sessions that block one another for real: a session in master that updated a row of
/// this database and sits idle with its transaction open, a second that holds a row of its own and waits for the
/// first, and a third that waits for the second; a page lock; a parallel request blocked through one of its workers;
/// writers under optimized locking, where the server can turn it on. Then the logins without the server permission,
/// with it denied, and with it.
/// </summary>
[TestFixture]
public class ActiveRequestsSchemaReaderTests
{
    private static TestDatabase _db = null!;

    private static SchemaReader Owner => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();

        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        Execute(conn, "CREATE TABLE dbo.LockProbe (Id INT NOT NULL CONSTRAINT PK_LockProbe PRIMARY KEY, V INT NOT NULL);");
        Execute(conn, """
            INSERT INTO dbo.LockProbe (Id, V)
            SELECT n, 0 FROM (SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects a CROSS JOIN sys.all_objects b) x;
            """);
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    private static JsonElement Parse(string json) => JsonSerializer.Deserialize<JsonElement>(json);

    private static JsonElement Request(JsonElement result, int session) =>
        result.GetProperty("requests").EnumerateArray().Single(r => r.GetProperty("session_id").GetInt32() == session);

    [Test]
    public void Nothing_Running_ListsNothing_LeavingOutTheToolsOwnRequest()
    {
        var result = Parse(Owner.GetActiveRequests(50));

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("request_count").GetInt32(), Is.EqualTo(0));
            Assert.That(result.GetProperty("blocking_chains").GetArrayLength(), Is.EqualTo(0));
            Assert.That(result.GetProperty("database").GetString(), Is.EqualTo(TestDatabase.DatabaseName));
        });
    }

    [Test]
    public void Chain_IsFollowedToTheIdleSessionInAnotherDatabase_ThatHoldsTheLock()
    {
        using var scene = BlockingScene.Start(_db);

        var result = Parse(Owner.GetActiveRequests(50));
        var waiting = Request(result, scene.Waiting);
        var last = Request(result, scene.Last);
        var chain = result.GetProperty("blocking_chains").EnumerateArray().Single();
        var head = result.GetProperty("blockers").EnumerateArray().Single(b => b.GetProperty("session_id").GetInt32() == scene.Head);

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("blocked_count").GetInt32(), Is.EqualTo(2));
            Assert.That(waiting.GetProperty("blocking_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(last.GetProperty("blocking_session_id").GetInt32(), Is.EqualTo(scene.Waiting));
            Assert.That(last.GetProperty("head_blocker_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(waiting.GetProperty("wait_type").GetString(), Does.StartWith("LCK_M_"));
            Assert.That(waiting.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.LockProbe"));
            Assert.That(waiting.GetProperty("wait_index").GetString(), Is.EqualTo("PK_LockProbe"));
            Assert.That(waiting.GetProperty("wait_resource_description").GetString(), Does.Contain("keylock"));
            Assert.That(waiting.GetProperty("transaction_begin_time").ValueKind, Is.EqualTo(JsonValueKind.String));
            Assert.That(waiting.GetProperty("statement_text").GetString(), Does.Contain("LockProbe"));
            Assert.That(waiting.GetProperty("plan_handle").GetString(), Does.StartWith("0x"));
            Assert.That(waiting.TryGetProperty("login_name", out _), Is.True);

            Assert.That(chain.GetProperty("head_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(chain.GetProperty("head_in_requests").GetBoolean(), Is.False);
            Assert.That(chain.GetProperty("blocked_session_ids").EnumerateArray().Select(s => s.GetInt32()),
                Is.EquivalentTo(new[] { scene.Waiting, scene.Last }));

            Assert.That(head.GetProperty("status").GetString(), Is.EqualTo("sleeping"));
            Assert.That(head.GetProperty("database").GetString(), Is.EqualTo("master"));
            Assert.That(head.GetProperty("open_transaction_count").GetInt32(), Is.EqualTo(1));
            Assert.That(head.GetProperty("transaction_begin_time").ValueKind, Is.EqualTo(JsonValueKind.String));
            Assert.That(head.GetProperty("last_batch_text").GetString(), Does.Contain("UPDATE"));
            Assert.That(head.TryGetProperty("command", out _), Is.False, "an idle session runs nothing");
            Assert.That(result.GetProperty("notes").EnumerateArray().Select(n => n.GetString()), Has.Some.Contains("sleeping"));
        });
    }

    [Test]
    public void TopOne_ListsTheLongestRunning_AndTheChainsStillCoverTheRest()
    {
        using var scene = BlockingScene.Start(_db);

        var result = Parse(Owner.GetActiveRequests(1));
        var chain = result.GetProperty("blocking_chains").EnumerateArray().Single();

        Assert.Multiple(() =>
        {
            Assert.That(result.GetProperty("requests_shown").GetInt32(), Is.EqualTo(1));
            Assert.That(result.GetProperty("request_count").GetInt32(), Is.EqualTo(2));
            Assert.That(result.GetProperty("truncated").GetBoolean(), Is.True);
            Assert.That(result.GetProperty("requests")[0].GetProperty("session_id").GetInt32(), Is.EqualTo(scene.Waiting));
            Assert.That(chain.GetProperty("blocked_session_ids").GetArrayLength(), Is.EqualTo(2));
        });
    }

    [Test]
    public void PageLockWait_IsNamedByThePartitionItsTaskWaitsOn()
    {
        using var scene = BlockingScene.Start(_db,
            holder: "BEGIN TRANSACTION; SELECT COUNT(*) FROM dbo.LockProbe WITH (PAGLOCK, XLOCK) WHERE Id = 1500;",
            holderDatabase: TestDatabase.DatabaseName,
            waiter: "SELECT V FROM dbo.LockProbe WITH (PAGLOCK) WHERE Id = 1500;");

        var waiting = Request(Parse(Owner.GetActiveRequests(50)), scene.Waiting);

        Assert.Multiple(() =>
        {
            Assert.That(waiting.GetProperty("wait_resource").GetString(), Does.StartWith("PAGE:"));
            Assert.That(waiting.GetProperty("wait_resource_description").GetString(), Does.StartWith("pagelock"));
            Assert.That(waiting.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.LockProbe"));
            Assert.That(waiting.GetProperty("wait_index").GetString(), Is.EqualTo("PK_LockProbe"));
            // The page lookup, from SQL Server 2019, would name the same table and index, and add the page's type.
            Assert.That(waiting.TryGetProperty("wait_page_type", out _), Is.False, "named by its partition, not by its page");
        });
    }

    /// <remarks>
    /// The waiter queues on the schema lock of an ALTER left open in a transaction, which the catalog views and
    /// OBJECT_NAME wait on too: the lookup of the table's name gives up after two seconds instead of holding the whole
    /// answer for the command timeout, 30 seconds here.
    /// </remarks>
    [Test]
    public void RequestQueuedBehindDdl_IsListed_WithoutWaitingOnTheCatalog()
    {
        using var scene = BlockingScene.Start(_db,
            holder: "BEGIN TRANSACTION; ALTER TABLE dbo.LockProbe ADD DdlProbe INT NULL;",
            holderDatabase: TestDatabase.DatabaseName,
            waiter: "SELECT COUNT(*) FROM dbo.LockProbe;");

        var watch = System.Diagnostics.Stopwatch.StartNew();
        var result = Parse(Owner.GetActiveRequests(50));
        watch.Stop();
        var waiting = Request(result, scene.Waiting);

        Assert.Multiple(() =>
        {
            Assert.That(watch.Elapsed, Is.LessThan(TimeSpan.FromSeconds(15)));
            Assert.That(waiting.GetProperty("wait_type").GetString(), Does.StartWith("LCK_M_"));
            Assert.That(waiting.GetProperty("blocking_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(result.GetProperty("visibility").GetProperty("unavailable").EnumerateArray()
                    .Select(u => (u.GetProperty("section").GetString(), u.GetProperty("error_number").GetInt32())),
                Has.Member(("wait_objects", 1222)));
        });
    }

    /// <remarks>
    /// One MARS session runs two requests at once: one streams rows its client has not read, the other waits on a row the
    /// head holds. Each keeps its own wait and blocker, though both are of the same session.
    /// </remarks>
    [Test]
    public void MarsSession_TwoRequests_EachKeepsItsOwnBlocker()
    {
        var unpooled = new SqlConnectionStringBuilder(_db.ConnectionString) { Pooling = false };
        using var head = new SqlConnection(unpooled.ConnectionString);
        head.Open();
        Execute(head, "BEGIN TRANSACTION; UPDATE dbo.LockProbe SET V = V + 1 WHERE Id = 1500;");
        unpooled.MultipleActiveResultSets = true;
        using var session = new SqlConnection(unpooled.ConnectionString);
        session.Open();
        // SqlClient gives a MARS connection's ServerProcessId as 0.
        int sessionId;
        using (var spid = session.CreateCommand())
        {
            spid.CommandText = "SELECT @@SPID;";
            sessionId = Convert.ToInt32(spid.ExecuteScalar());
        }
        // More rows than the network buffers hold, so that the request waits on its client; few enough to drain at once.
        using var streaming = session.CreateCommand();
        streaming.CommandText = "SELECT TOP (200000) a.object_id AS MarsStreaming FROM sys.all_objects a CROSS JOIN sys.all_objects b;";
        var rows = streaming.ExecuteReader();
        Task? blockedTask = null;
        try
        {
            rows.Read();
            using var blocked = session.CreateCommand();
            blocked.CommandText = "SELECT V AS MarsBlocked FROM dbo.LockProbe WHERE Id = 1500;";
            blocked.CommandTimeout = 120;
            blockedTask = blocked.ExecuteScalarAsync();
            WaitUntilBlockedBy(head.ServerProcessId);

            var result = Parse(Owner.GetActiveRequests(50));
            var mine = result.GetProperty("requests").EnumerateArray()
                .Where(r => r.GetProperty("session_id").GetInt32() == sessionId).ToList();
            var waiting = mine.Single(r => r.GetProperty("statement_text").GetString()!.Contains("MarsBlocked"));
            var reading = mine.Single(r => r.GetProperty("statement_text").GetString()!.Contains("MarsStreaming"));

            Assert.Multiple(() =>
            {
                Assert.That(waiting.GetProperty("blocking_session_id").GetInt32(), Is.EqualTo(head.ServerProcessId));
                Assert.That(waiting.GetProperty("head_blocker_session_id").GetInt32(), Is.EqualTo(head.ServerProcessId));
                Assert.That(reading.TryGetProperty("blocking_session_id", out _), Is.False, "the streaming request is not blocked");
                Assert.That(reading.TryGetProperty("head_blocker_session_id", out _), Is.False);
                Assert.That(reading.TryGetProperty("wait_resource_description", out var description)
                            && description.GetString()!.Contains("keylock"), Is.False, "the lock wait is the other request's");
                Assert.That(result.GetProperty("blocked_count").GetInt32(), Is.EqualTo(1));
            });
        }
        finally
        {
            // The head goes first: the session's streaming request cannot send the rest of its rows while its other
            // request waits on the lock, so the reader would close only after the lock wait ends.
            Execute(head, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;");
            try
            {
                blockedTask?.Wait(TimeSpan.FromSeconds(30));
            }
            catch (AggregateException)
            {
            }
            rows.Dispose();
        }

        void WaitUntilBlockedBy(int blocker)
        {
            using var observer = new SqlConnection(_db.ConnectionStringFor("master"));
            observer.Open();
            var deadline = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = $"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = {sessionId} AND blocking_session_id = {blocker};";
                if ((int)cmd.ExecuteScalar()! > 0) return;
                Thread.Sleep(100);
            }
            Assert.Fail($"The MARS session's second request never showed as blocked by {blocker}.");
        }
    }

    /// <remarks>
    /// The request itself waits on its workers (CXCONSUMER, or CXPACKET before SQL Server 2016 SP2), with no
    /// blocking_session_id; one worker waits on the head's lock, which only sys.dm_os_waiting_tasks shows. The
    /// 1 = (SELECT 1) keeps the plan from being trivial, which SQL Server never makes parallel, hint or not.
    /// </remarks>
    [Test]
    public void ParallelRequest_BlockedThroughOneWorker_GivesThatWorkersWaitAndTable()
    {
        using var scene = BlockingScene.Start(_db,
            holder: "BEGIN TRANSACTION; UPDATE dbo.LockProbe SET V = V + 1 WHERE Id = 1500;",
            holderDatabase: TestDatabase.DatabaseName,
            waiter: "SELECT COUNT(*) FROM dbo.LockProbe WITH (READCOMMITTEDLOCK) WHERE V >= 0 AND 1 = (SELECT 1) "
                    + "OPTION (MAXDOP 4, USE HINT('ENABLE_PARALLEL_PLAN_PREFERENCE'));");

        var result = Parse(Owner.GetActiveRequests(50));
        var waiting = Request(result, scene.Waiting);
        Assume.That(waiting.GetProperty("dop").GetInt32(), Is.GreaterThan(1),
            "SQL Server ran the query serially: Express editions, LocalDB among them, make no parallel plan "
            + "(NoParallelPlansInDesktopOrExpressEdition), nor does a server with a single scheduler.");

        Assert.Multiple(() =>
        {
            Assert.That(waiting.GetProperty("wait_type").GetString(), Does.StartWith("CX"));
            Assert.That(waiting.GetProperty("task_wait_type").GetString(), Does.StartWith("LCK_M_"));
            Assert.That(waiting.GetProperty("blocking_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(waiting.GetProperty("head_blocker_session_id").GetInt32(), Is.EqualTo(scene.Head));
            Assert.That(waiting.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.LockProbe"));
            Assert.That(waiting.GetProperty("wait_index").GetString(), Is.EqualTo("PK_LockProbe"));
            Assert.That(result.GetProperty("blocked_count").GetInt32(), Is.EqualTo(1));
        });
    }

    /// <remarks>
    /// Under optimized locking a writer waits on the transaction that modified the row, and wait_resource puts that
    /// transaction before the row: "XACT: 5:12771:0 KEY: 5:72057594046840832 (8194443284a0)". It needs SQL Server
    /// 2025, or Azure SQL Database, with accelerated database recovery, which Express editions, LocalDB among them,
    /// cannot turn on; elsewhere the test is ignored.
    /// </remarks>
    [Test]
    public void OptimizedLocking_AWriterWaitingOnTheRowsTransaction_IsNamedByTheRow()
    {
        const string database = TestDatabase.DatabaseName + "_OptimizedLocking";
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        DropDatabaseIfExists(master, database);
        Execute(master, $"CREATE DATABASE [{database}];");
        try
        {
            try
            {
                Execute(master, $"ALTER DATABASE [{database}] SET ACCELERATED_DATABASE_RECOVERY = ON;");
                Execute(master, $"ALTER DATABASE [{database}] SET OPTIMIZED_LOCKING = ON;");
            }
            catch (SqlException ex)
            {
                Assert.Ignore($"Optimized locking cannot be turned on in this server: {ex.Message}");
            }

            using (var conn = new SqlConnection(_db.ConnectionStringFor(database)))
            {
                conn.Open();
                Execute(conn, "CREATE TABLE dbo.RowProbe (Id INT NOT NULL CONSTRAINT PK_RowProbe PRIMARY KEY, V INT NOT NULL);");
                Execute(conn, "CREATE TABLE dbo.HeapProbe (Id INT NOT NULL, V INT NOT NULL);");
                foreach (var table in new[] { "RowProbe", "HeapProbe" })
                    Execute(conn, $"INSERT INTO dbo.{table} (Id, V) SELECT TOP (100) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 0 FROM sys.all_objects;");
            }

            var reader = new SchemaReader(_db.ConnectionStringFor(database));
            JsonElement Waiting(string table)
            {
                using var scene = BlockingScene.Start(_db,
                    holder: $"BEGIN TRANSACTION; UPDATE dbo.{table} SET V = V + 1 WHERE Id = 7;", holderDatabase: database,
                    waiter: $"UPDATE dbo.{table} SET V = V + 1 WHERE Id = 7;", waiterDatabase: database);
                return Request(Parse(reader.GetActiveRequests(50)), scene.Waiting);
            }
            var key = Waiting("RowProbe");
            var row = Waiting("HeapProbe");

            Assert.Multiple(() =>
            {
                Assert.That(key.GetProperty("wait_type").GetString(), Does.StartWith("LCK_M_S_XACT"));
                Assert.That(key.GetProperty("wait_resource").GetString(), Does.StartWith("XACT:").And.Contain("KEY:"));
                Assert.That(key.GetProperty("wait_resource_description").GetString(), Does.Contain("UnderlyingResource"));
                Assert.That(key.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.RowProbe"));
                Assert.That(key.GetProperty("wait_index").GetString(), Is.EqualTo("PK_RowProbe"));

                // A heap row's description names no partition, so the page it is on names the table.
                Assert.That(row.GetProperty("wait_resource").GetString(), Does.StartWith("XACT:").And.Contain("RID:"));
                Assert.That(row.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.HeapProbe"));
                Assert.That(row.GetProperty("wait_page_type").GetString(), Is.EqualTo("DATA_PAGE"));
            });
        }
        finally
        {
            DropDatabaseIfExists(master, database);
        }
    }

    [Test]
    public void PageLookup_NamesTheTableIndexAndTypeOfAPage_OnSqlServer2019AndLater()
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), DB_ID(), pl.file_id, pl.page_id
            FROM dbo.LockProbe CROSS APPLY sys.fn_PhysLocCracker(%%physloc%%) pl
            WHERE Id = 1500;
            """;
        int major, database, file;
        long page;
        using (var located = cmd.ExecuteReader())
        {
            located.Read();
            (major, database, file, page) = (located.GetInt32(0), Convert.ToInt32(located.GetValue(1)),
                Convert.ToInt32(located.GetValue(2)), Convert.ToInt64(located.GetValue(3)));
        }
        if (major < 15) Assert.Ignore("sys.dm_db_page_info came with SQL Server 2019.");

        var pages = Owner.ReadPageObjects(conn, [(42, new SchemaReader.WaitResource("PAGE", database, null, null, file, page))]);

        Assert.That(pages[42], Is.EqualTo(("dbo.LockProbe", "PK_LockProbe", "DATA_PAGE")));
    }

    /// <remarks>
    /// sys.dm_db_page_info fails with error 916 for a page of a database the login cannot open, and one such page fails
    /// the whole lookup: such a page is left out, and the others are still named.
    /// </remarks>
    [Test]
    public void PageLookup_LeavesOutAPageOfADatabaseTheLoginCannotOpen()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        const string closed = TestDatabase.DatabaseName + "_Closed";
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        DropDatabaseIfExists(master, closed);
        Execute(master, $"CREATE DATABASE [{closed}];");
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            var (major, here) = LocatePage(_db.ConnectionString, "dbo.LockProbe", 1500);
            if (major < 15) Assert.Ignore("sys.dm_db_page_info came with SQL Server 2019.");
            using (var conn = new SqlConnection(_db.ConnectionStringFor(closed)))
            {
                conn.Open();
                Execute(conn, "CREATE TABLE dbo.ClosedProbe (Id INT NOT NULL, V INT NOT NULL); INSERT dbo.ClosedProbe (Id, V) VALUES (1, 0);");
            }
            var (_, there) = LocatePage(_db.ConnectionStringFor(closed), "dbo.ClosedProbe", 1);

            // The reader has a user in the test database alone.
            using var asReader = new SqlConnection(new SqlConnectionStringBuilder(_db.ConnectionString) { Pooling = false }.ConnectionString);
            asReader.Open();
            Execute(asReader, $"EXECUTE AS LOGIN = '{TestDatabase.ReaderLogin}';");
            var pages = Owner.ReadPageObjects(asReader, [(1, here), (2, there)]);

            Assert.Multiple(() =>
            {
                Assert.That(pages[1].Object, Is.EqualTo("dbo.LockProbe"));
                Assert.That(pages.ContainsKey(2), Is.False);
            });
        }
        finally
        {
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
            DropDatabaseIfExists(master, closed);
        }
    }

    /// <summary>The server's major version, and the page that holds the row of <paramref name="table"/> with that Id.</summary>
    private static (int Major, SchemaReader.WaitResource Page) LocatePage(string connectionString, string table, int id)
    {
        using var conn = new SqlConnection(connectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int), DB_ID(), pl.file_id, pl.page_id
            FROM {table} CROSS APPLY sys.fn_PhysLocCracker(%%physloc%%) pl
            WHERE Id = {id};
            """;
        using var located = cmd.ExecuteReader();
        located.Read();
        return (located.GetInt32(0), new SchemaReader.WaitResource("PAGE", Convert.ToInt32(located.GetValue(1)), null, null,
            Convert.ToInt32(located.GetValue(2)), Convert.ToInt64(located.GetValue(3))));
    }

    #region Permissions

    [Test]
    public void Reader_WithoutTheServerPermission_FailsRatherThanReportNothingRunning()
    {
        var ex = Assert.Throws<ToolInputException>(() => _db.ReaderAs(TestDatabase.ReaderLogin).GetActiveRequests(50));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.StartWith("Listing the requests of other sessions needs VIEW SERVER")
                .And.Contain("own session alone"));
            Assert.That(ex.Hint, Does.Contain("GRANT VIEW SERVER").And.Contain(TestDatabase.ReaderLogin));
        });
    }

    [Test]
    public void Reader_WithTheServerPermissionDeniedThroughARole_IsToldNoGrantLiftsIt()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        const string role = "ElektoMcpTest_monitoring";
        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'{role}') CREATE SERVER ROLE [{role}];");
        Execute(master, $"DENY VIEW SERVER STATE TO [{role}];");
        Execute(master, $"ALTER SERVER ROLE [{role}] ADD MEMBER [{TestDatabase.ReaderLogin}];");
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            var ex = Assert.Throws<ToolInputException>(() => _db.ReaderAs(TestDatabase.ReaderLogin).GetActiveRequests(50));

            Assert.Multiple(() =>
            {
                Assert.That(ex!.Message, Does.Contain($"denied to [{role}]"));
                Assert.That(ex.Hint, Does.Not.Contain("GRANT VIEW"));
            });
        }
        finally
        {
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
            Execute(master, $"ALTER SERVER ROLE [{role}] DROP MEMBER [{TestDatabase.ReaderLogin}];");
            Execute(master, $"DROP SERVER ROLE [{role}];");
        }
    }

    [Test]
    public void Reader_WithTheServerPermission_SeesTheOtherSessions()
    {
        if (_db.RestrictedLoginsUnavailable is not null) Assert.Ignore(_db.RestrictedLoginsUnavailable);

        using var master = new SqlConnection(_db.ConnectionStringFor("master"));
        master.Open();
        Execute(master, $"GRANT VIEW SERVER STATE TO [{TestDatabase.ReaderLogin}];");
        try
        {
            using var scene = BlockingScene.Start(_db);
            var result = Parse(_db.ReaderAs(TestDatabase.ReaderLogin).GetActiveRequests(50));

            Assert.Multiple(() =>
            {
                Assert.That(result.GetProperty("request_count").GetInt32(), Is.EqualTo(2));
                Assert.That(result.GetProperty("blocking_chains")[0].GetProperty("head_session_id").GetInt32(), Is.EqualTo(scene.Head));
            });
        }
        finally
        {
            Execute(master, $"REVOKE VIEW SERVER STATE FROM [{TestDatabase.ReaderLogin}];");
        }
    }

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

    /// <summary>
    /// Three sessions of the test server's login, unpooled: the head holds a lock and runs nothing; the waiting one
    /// holds a row of its own, then waits for the head; the last waits for the waiting one. Disposing rolls the head
    /// back, lets the others finish and closes them all.
    /// </summary>
    private sealed class BlockingScene : IDisposable
    {
        private readonly SqlConnection _head;
        private readonly SqlConnection _waiting;
        private readonly SqlConnection? _last;
        private readonly Task _waitingTask;
        private readonly Task? _lastTask;

        public int Head { get; }
        public int Waiting { get; }
        public int Last { get; }

        private BlockingScene(SqlConnection head, SqlConnection waiting, SqlConnection? last, Task waitingTask, Task? lastTask,
            int headId, int waitingId, int lastId)
        {
            (_head, _waiting, _last, _waitingTask, _lastTask) = (head, waiting, last, waitingTask, lastTask);
            (Head, Waiting, Last) = (headId, waitingId, lastId);
        }

        /// <param name="holder">What the head runs, opening the transaction that holds the lock.</param>
        /// <param name="holderDatabase">The database the head runs it from: by default master, so the chain leaves the database.</param>
        /// <param name="waiter">What the waiting session runs once it holds its own row; without the default, no third session.</param>
        /// <param name="waiterDatabase">The database the waiting session runs in.</param>
        public static BlockingScene Start(TestDatabase db, string? holder = null, string holderDatabase = "master", string? waiter = null,
            string waiterDatabase = TestDatabase.DatabaseName)
        {
            var unpooled = (string database) => new SqlConnectionStringBuilder(db.ConnectionStringFor(database)) { Pooling = false }.ConnectionString;
            var withThird = holder is null;

            // A scene that fails half-built closes what it opened: an unpooled session left open would keep its locks,
            // and every later scene would queue behind them.
            var head = Open(unpooled(holderDatabase));
            SqlConnection? waiting = null, last = null;
            try
            {
                Execute(head, holder ?? $"BEGIN TRANSACTION; UPDATE [{TestDatabase.DatabaseName}].dbo.LockProbe SET V = V + 1 WHERE Id = 1;");

                waiting = Open(unpooled(waiterDatabase));
                if (withThird) Execute(waiting, "BEGIN TRANSACTION; UPDATE dbo.LockProbe SET V = V + 1 WHERE Id = 2;");
                var waitingTask = Background(waiting, waiter ?? "SELECT V FROM dbo.LockProbe WHERE Id = 1;");
                var scene = new BlockingScene(head, waiting, null, waitingTask, null, SessionId(head), SessionId(waiting), 0);
                scene.WaitUntilBlocked(db, scene.Waiting);
                if (!withThird) return scene;

                // Started once the second is blocked, so that the second has run longer.
                last = Open(unpooled(TestDatabase.DatabaseName));
                var lastTask = Background(last, "SELECT V FROM dbo.LockProbe WHERE Id = 2;");
                scene = new BlockingScene(head, waiting, last, waitingTask, lastTask, scene.Head, scene.Waiting, SessionId(last));
                scene.WaitUntilBlocked(db, scene.Last);
                return scene;
            }
            catch
            {
                last?.Dispose();
                waiting?.Dispose();
                head.Dispose();
                throw;
            }
        }

        private static SqlConnection Open(string connectionString)
        {
            var conn = new SqlConnection(connectionString);
            conn.Open();
            return conn;
        }

        private static int SessionId(SqlConnection conn) => conn.ServerProcessId;

        private static Task Background(SqlConnection conn, string sql)
        {
            var cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            cmd.CommandTimeout = 120;
            return cmd.ExecuteNonQueryAsync();
        }

        /// <summary>
        /// Waits, up to 15 seconds, until SQL Server shows <paramref name="session"/> blocked by another: in its request,
        /// or, for a parallel request, in one of its tasks.
        /// </summary>
        private void WaitUntilBlocked(TestDatabase db, int session)
        {
            using var observer = new SqlConnection(db.ConnectionStringFor("master"));
            observer.Open();
            var deadline = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = $"""
                    SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.dm_exec_requests
                                             WHERE session_id = {session} AND blocking_session_id NOT IN (0, {session}))
                                  OR EXISTS (SELECT 1 FROM sys.dm_os_waiting_tasks
                                             WHERE session_id = {session} AND blocking_session_id <> {session})
                                THEN 1 ELSE 0 END;
                    """;
                if ((int)cmd.ExecuteScalar()! == 1) return;
                Thread.Sleep(100);
            }
            Dispose();
            Assert.Fail($"Session {session} of the scene never showed as blocked.");
        }

        public void Dispose()
        {
            try
            {
                Execute(_head, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;");
                Finish(_waitingTask);
                Execute(_waiting, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;");
                if (_lastTask is not null) Finish(_lastTask);
            }
            finally
            {
                _last?.Dispose();
                _waiting.Dispose();
                _head.Dispose();
            }
        }

        /// <summary>Lets a background command end; how it ended is no concern of the cleanup.</summary>
        private static void Finish(Task task)
        {
            try
            {
                task.Wait(TimeSpan.FromSeconds(30));
            }
            catch (AggregateException)
            {
            }
        }
    }
}
