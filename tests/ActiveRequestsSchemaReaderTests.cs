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
/// first, and a third that waits for the second. Then the logins without the server permission, with it denied, and
/// with it.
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
    public void PageWait_IsNamedFromThePage_OnSqlServer2019AndLater()
    {
        using var probe = new SqlConnection(_db.ConnectionString);
        probe.Open();
        using (var version = probe.CreateCommand())
        {
            version.CommandText = "SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int);";
            if ((int)version.ExecuteScalar()! < 15) Assert.Ignore("page_resource and sys.dm_db_page_info came with SQL Server 2019.");
        }

        using var scene = BlockingScene.Start(_db,
            holder: "BEGIN TRANSACTION; SELECT COUNT(*) FROM dbo.LockProbe WITH (PAGLOCK, XLOCK) WHERE Id = 1500;",
            holderDatabase: TestDatabase.DatabaseName,
            waiter: "SELECT V FROM dbo.LockProbe WITH (PAGLOCK) WHERE Id = 1500;");

        var waiting = Request(Parse(Owner.GetActiveRequests(50)), scene.Waiting);

        Assert.Multiple(() =>
        {
            Assert.That(waiting.GetProperty("wait_resource").GetString(), Does.StartWith("PAGE:"));
            Assert.That(waiting.GetProperty("wait_object").GetString(), Is.EqualTo("dbo.LockProbe"));
            Assert.That(waiting.GetProperty("wait_index").GetString(), Is.EqualTo("PK_LockProbe"));
        });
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
        public static BlockingScene Start(TestDatabase db, string? holder = null, string holderDatabase = "master", string? waiter = null)
        {
            var unpooled = (string database) => new SqlConnectionStringBuilder(db.ConnectionStringFor(database)) { Pooling = false }.ConnectionString;
            var withThird = holder is null;

            var head = Open(unpooled(holderDatabase));
            Execute(head, holder ?? $"BEGIN TRANSACTION; UPDATE [{TestDatabase.DatabaseName}].dbo.LockProbe SET V = V + 1 WHERE Id = 1;");

            var waiting = Open(unpooled(TestDatabase.DatabaseName));
            if (withThird) Execute(waiting, "BEGIN TRANSACTION; UPDATE dbo.LockProbe SET V = V + 1 WHERE Id = 2;");
            var waitingTask = Background(waiting, waiter ?? "SELECT V FROM dbo.LockProbe WHERE Id = 1;");
            var scene = new BlockingScene(head, waiting, null, waitingTask, null, SessionId(head), SessionId(waiting), 0);
            scene.WaitUntilBlocked(db, scene.Waiting);
            if (!withThird) return scene;

            // Started once the second is blocked, so that the second has run longer.
            var last = Open(unpooled(TestDatabase.DatabaseName));
            var lastTask = Background(last, "SELECT V FROM dbo.LockProbe WHERE Id = 2;");
            scene = new BlockingScene(head, waiting, last, waitingTask, lastTask, scene.Head, scene.Waiting, SessionId(last));
            scene.WaitUntilBlocked(db, scene.Last);
            return scene;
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

        /// <summary>Waits, up to 15 seconds, until SQL Server shows <paramref name="session"/> blocked.</summary>
        private void WaitUntilBlocked(TestDatabase db, int session)
        {
            using var observer = new SqlConnection(db.ConnectionStringFor("master"));
            observer.Open();
            var deadline = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = $"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND session_id = {session};";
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
