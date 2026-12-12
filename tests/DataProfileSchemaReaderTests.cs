// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Text.Json;
using Elekto.Mcp.Sql.Data;
using Elekto.Mcp.Sql.Tests.Infrastructure;
using Microsoft.Data.SqlClient;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// get_data_profile by column type. SQL Server cannot count distinct, order or convert to text some
/// types, and one such column used to fail the profile of the whole table, so each is profiled next to
/// ordinary ones. The others are ordered as their type orders them, not as their text would sort. The
/// tables live in a schema of their own, added to the test database.
/// </summary>
[TestFixture]
public class DataProfileSchemaReaderTests
{
    private static readonly string[] NotCompared = ["distinct_count", "min_value", "max_value", "top_values"];
    private static readonly string[] NotConverted = ["min_value", "max_value", "top_values"];

    private static TestDatabase _db = null!;

    private static SchemaReader Reader => new(_db.ConnectionString);

    [OneTimeSetUp]
    public static async Task CreateDatabase()
    {
        _db = await TestDatabase.CreateAsync();
        Execute("CREATE SCHEMA profiles;");
        Execute("CREATE TYPE profiles.LegacyNote FROM text;");
        Execute("CREATE TYPE profiles.Moment FROM datetime;");
        Execute("CREATE TYPE profiles.Flag FROM bit;");
    }

    [OneTimeTearDown]
    public static void DropDatabase() => _db?.Dispose();

    [TestCase("xml", "xml", "N'<a>1</a>'")]
    [TestCase("json", "json", "N'{\"a\":1}'")]
    [TestCase("vector", "vector(3)", "N'[1,2,3]'")]
    [TestCase("text", "text", "'abc'")]
    [TestCase("ntext", "ntext", "N'abc'")]
    [TestCase("image", "image", "0x414243")]
    [TestCase("geography", "geography", "geography::Point(1, 2, 4326)")]
    [TestCase("geometry", "geometry", "geometry::Point(1, 2, 0)")]
    [TestCase("LegacyNote", "profiles.LegacyNote", "'abc'")]
    public void GetDataProfile_TypeThatCannotBeCompared_ReportsNullsAndSaysWhyNotTheRest(
        string type, string declaration, string value)
    {
        var columns = ProfileOf($"Compare_{type}", type, declaration, value);

        AssertOrdinaryColumns(columns);
        var column = columns["Value"];
        Assert.Multiple(() =>
        {
            AssertNullCounts(column);
            AssertUnavailable(column, NotCompared, "cannot compare");
        });
    }

    [Test]
    public void GetDataProfile_RowVersion_CountsDistinctAndSaysWhyNotTheRest()
    {
        Execute("CREATE TABLE profiles.Versions (Id INT NOT NULL, Name VARCHAR(20) NULL, Value ROWVERSION);");
        Execute("INSERT INTO profiles.Versions (Id, Name) VALUES (1, 'one'), (2, 'two'), (3, 'two');");

        var columns = Profile(Reader, "Versions");

        AssertOrdinaryColumns(columns);
        var column = columns["Value"];
        Assert.Multiple(() =>
        {
            Assert.That(column.GetProperty("total_rows").GetInt64(), Is.EqualTo(3));
            Assert.That(column.GetProperty("null_count").GetInt64(), Is.Zero);
            Assert.That(column.GetProperty("distinct_count").GetInt64(), Is.EqualTo(3));
            AssertUnavailable(column, NotConverted, "cannot convert");
        });
    }

    [TestCase("hierarchyid", "'/1/'", "/1/")]
    [TestCase("sql_variant", "CAST(7 AS INT)", "7")]
    public void GetDataProfile_UnusualTypeThatCanBeCompared_IsProfiledInFull(string type, string value, string text)
    {
        var columns = ProfileOf($"Full_{type}", type, type, value);

        AssertOrdinaryColumns(columns);
        var column = columns["Value"];
        Assert.Multiple(() =>
        {
            AssertNullCounts(column);
            Assert.That(column.GetProperty("distinct_count").GetInt64(), Is.EqualTo(1));
            Assert.That(column.GetProperty("min_value").GetString(), Is.EqualTo(text));
            Assert.That(column.GetProperty("max_value").GetString(), Is.EqualTo(text));
            Assert.That(column.GetProperty("top_values")[0].GetProperty("frequency").GetInt64(), Is.EqualTo(2));
            Assert.That(column.TryGetProperty("unavailable", out _), Is.False);
        });
    }

    /// <summary>Values whose text sorts in another order than they do, except for bit, which MIN and MAX refuse.</summary>
    [TestCase("INT", "(9), (10), (100), (-5)", "-5", "100")]
    [TestCase("DECIMAL(9,2)", "(9.5), (10.25), (-100)", "-100.00", "10.25")]
    [TestCase("FLOAT", "(9.5), (100), (20)", "9.5", "100")]
    [TestCase("DATETIME", "('2023-12-01T10:11:12.123'), ('2024-04-01'), ('2025-02-28')",
        "2023-12-01 10:11:12.123", "2025-02-28 00:00:00.000")]
    [TestCase("SMALLDATETIME", "('2023-12-01T10:11:00'), ('2024-04-01'), ('2025-02-28')",
        "2023-12-01 10:11:00.000", "2025-02-28 00:00:00.000")]
    [TestCase("profiles.Moment", "('2023-12-01T10:11:12.123'), ('2024-04-01'), ('2025-02-28')",
        "2023-12-01 10:11:12.123", "2025-02-28 00:00:00.000")]
    [TestCase("DATETIMEOFFSET(0)", "('2025-01-01T01:00:00+05:00'), ('2024-12-31T23:00:00+00:00')",
        "2025-01-01 01:00:00 +05:00", "2024-12-31 23:00:00 +00:00")]
    [TestCase("HIERARCHYID", "('/1/'), ('/9/'), ('/10/')", "/1/", "/10/")]
    [TestCase("SQL_VARIANT", "(CAST(9 AS SQL_VARIANT)), (CAST(10 AS SQL_VARIANT))", "9", "10")]
    [TestCase("VARBINARY(8)", "(0x414243), (0xFF), (0x09)", "0x09", "0xFF")]
    [TestCase("BINARY(2)", "(0x4142), (0xFF00)", "0x4142", "0xFF00")]
    [TestCase("BIT", "(1), (0)", "0", "1")]
    [TestCase("profiles.Flag", "(1), (0)", "0", "1")]
    public void GetDataProfile_MinimumAndMaximum_FollowTheOrderOfTheType(
        string declaration, string values, string minimum, string maximum)
    {
        var table = NewTableName();
        Execute($"CREATE TABLE profiles.[{table}] (Value {declaration} NULL);");
        Execute($"INSERT INTO profiles.[{table}] VALUES {values}, (NULL);");

        var column = Profile(Reader, table)["Value"];

        Assert.Multiple(() =>
        {
            Assert.That(column.GetProperty("min_value").GetString(), Is.EqualTo(minimum));
            Assert.That(column.GetProperty("max_value").GetString(), Is.EqualTo(maximum));
            Assert.That(column.TryGetProperty("unavailable", out _), Is.False);
        });
    }

    /// <summary>Two values of the same minute read alike without their seconds, and bytes are not text.</summary>
    [TestCase("DATETIME", "('2025-01-31T10:11:12'), ('2025-01-31T10:11:13')",
        new[] { "2025-01-31 10:11:12.000", "2025-01-31 10:11:13.000" })]
    [TestCase("VARBINARY(8)", "(0x414243), (0xFF)", new[] { "0x414243", "0xFF" })]
    public void GetDataProfile_TopValues_ShowDatesInFullAndBinaryInHexadecimal(
        string declaration, string values, string[] expected)
    {
        var table = NewTableName();
        Execute($"CREATE TABLE profiles.[{table}] (Value {declaration} NULL);");
        Execute($"INSERT INTO profiles.[{table}] VALUES {values};");

        var top = Profile(Reader, table)["Value"].GetProperty("top_values");

        Assert.That(top.EnumerateArray().Select(v => v.GetProperty("value").GetString()), Is.EquivalentTo(expected));
    }

    /// <summary>
    /// SQL Server refuses the same operations on an encrypted column, whatever its type: none of them
    /// under randomized encryption, all but the distinct count under deterministic. The keys are metadata
    /// only, which is enough for a table whose encrypted columns hold no value.
    /// </summary>
    [Test]
    public void GetDataProfile_AlwaysEncryptedColumns_SayWhyNotTheRest()
    {
        Execute("""
            CREATE COLUMN MASTER KEY ProfileMasterKey
            WITH (KEY_STORE_PROVIDER_NAME = N'MSSQL_CERTIFICATE_STORE', KEY_PATH = N'CurrentUser/My/0000');
            """);
        Execute("""
            CREATE COLUMN ENCRYPTION KEY ProfileKey
            WITH VALUES (COLUMN_MASTER_KEY = ProfileMasterKey, ALGORITHM = 'RSA_OAEP', ENCRYPTED_VALUE = 0x01AB);
            """);
        Execute("""
            CREATE TABLE profiles.Encrypted (
                Id         INT         NOT NULL,
                Name       VARCHAR(20) NULL,
                Randomized INT ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = ProfileKey, ENCRYPTION_TYPE = RANDOMIZED,
                                               ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256') NULL,
                Fixed      INT ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = ProfileKey, ENCRYPTION_TYPE = DETERMINISTIC,
                                               ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256') NULL
            );
            """);
        Execute("INSERT INTO profiles.Encrypted (Id, Name) VALUES (1, 'one'), (2, 'two'), (3, 'two');");

        var columns = Profile(Reader, "Encrypted");

        AssertOrdinaryColumns(columns);
        Assert.Multiple(() =>
        {
            Assert.That(columns["Randomized"].GetProperty("null_count").GetInt64(), Is.EqualTo(3));
            AssertUnavailable(columns["Randomized"], NotCompared, "cannot compare");
            Assert.That(columns["Fixed"].GetProperty("null_count").GetInt64(), Is.EqualTo(3));
            Assert.That(columns["Fixed"].GetProperty("distinct_count").GetInt64(), Is.Zero);
            AssertUnavailable(columns["Fixed"], NotConverted, "cannot convert");
        });
    }

    /// <summary>The contrast an unavailable field is told from: no value to show is an answer, not a refusal.</summary>
    [Test]
    public void GetDataProfile_ColumnWithOnlyNulls_IsNotMarkedUnavailable()
    {
        Execute("CREATE TABLE profiles.OnlyNulls (Id INT NOT NULL, Value INT NULL);");
        Execute("INSERT INTO profiles.OnlyNulls (Id) VALUES (1), (2);");

        var column = Profile(Reader, "OnlyNulls")["Value"];

        Assert.Multiple(() =>
        {
            Assert.That(column.GetProperty("null_count").GetInt64(), Is.EqualTo(2));
            Assert.That(column.GetProperty("distinct_count").GetInt64(), Is.Zero);
            Assert.That(column.GetProperty("min_value").ValueKind, Is.EqualTo(JsonValueKind.Null));
            Assert.That(column.GetProperty("top_values").GetArrayLength(), Is.Zero);
            Assert.That(column.TryGetProperty("unavailable", out _), Is.False);
        });
    }

    [Test]
    public void GetDataProfile_LoginThatOnlyReads_GetsTheSameProfile()
    {
        CreateTable("AsReader", "xml", "N'<a>1</a>'");

        var columns = Profile(_db.ReaderAs(TestDatabase.ReaderLogin), "AsReader");

        AssertOrdinaryColumns(columns);
        Assert.Multiple(() =>
        {
            AssertNullCounts(columns["Value"]);
            AssertUnavailable(columns["Value"], NotCompared, "cannot compare");
        });
    }

    [Test]
    public void GetDataProfile_ColumnNameWithABracket_IsQuoted()
    {
        Execute("CREATE TABLE profiles.OddNames (Id INT NOT NULL, [Odd]]Name] INT NULL);");
        Execute("INSERT INTO profiles.OddNames VALUES (1, 10), (2, 10);");

        var column = Profile(Reader, "OddNames")["Odd]Name"];

        Assert.That(column.GetProperty("distinct_count").GetInt64(), Is.EqualTo(1));
    }

    /// <summary>A table name of the running test's own: its id, whose hyphen the tool would refuse.</summary>
    private static string NewTableName() => $"T{TestContext.CurrentContext.Test.ID.Replace('-', '_')}";

    private static Dictionary<string, JsonElement> ProfileOf(string table, string type, string declaration, string value)
    {
        if (!TypeExists(type)) Assert.Ignore($"This server has no {type} type.");

        CreateTable(table, declaration, value);
        return Profile(Reader, table);
    }

    /// <summary>Three rows; Value, of the type under test, sits between two ordinary columns and is null in one.</summary>
    private static void CreateTable(string table, string declaration, string value)
    {
        Execute($"CREATE TABLE profiles.[{table}] (Id INT NOT NULL, Value {declaration} NULL, Name VARCHAR(20) NULL);");
        Execute($"INSERT INTO profiles.[{table}] VALUES (1, {value}, 'one'), (2, {value}, 'two'), (3, NULL, 'two');");
    }

    private static Dictionary<string, JsonElement> Profile(SchemaReader reader, string table) =>
        JsonSerializer.Deserialize<JsonElement>(reader.GetDataProfile(table, "profiles", null, 5))
            .GetProperty("columns").EnumerateArray()
            .ToDictionary(c => c.GetProperty("column_name").GetString()!);

    private static void AssertOrdinaryColumns(Dictionary<string, JsonElement> columns)
    {
        var id = columns["Id"];
        var name = columns["Name"];
        Assert.Multiple(() =>
        {
            Assert.That(id.GetProperty("distinct_count").GetInt64(), Is.EqualTo(3));
            Assert.That(id.GetProperty("min_value").GetString(), Is.EqualTo("1"));
            Assert.That(id.GetProperty("max_value").GetString(), Is.EqualTo("3"));
            Assert.That(id.TryGetProperty("unavailable", out _), Is.False);
            Assert.That(name.GetProperty("distinct_count").GetInt64(), Is.EqualTo(2));
            Assert.That(name.GetProperty("top_values")[0].GetProperty("value").GetString(), Is.EqualTo("two"));
            Assert.That(name.GetProperty("top_values")[0].GetProperty("frequency").GetInt64(), Is.EqualTo(2));
            Assert.That(name.TryGetProperty("unavailable", out _), Is.False);
        });
    }

    private static void AssertNullCounts(JsonElement column)
    {
        Assert.That(column.GetProperty("total_rows").GetInt64(), Is.EqualTo(3));
        Assert.That(column.GetProperty("null_count").GetInt64(), Is.EqualTo(1));
        Assert.That(column.GetProperty("null_ratio").GetDecimal(), Is.EqualTo(0.333333m));
    }

    /// <summary>The fields are there and null, neither zero nor an empty list, and the column says why.</summary>
    private static void AssertUnavailable(JsonElement column, string[] fields, string reason)
    {
        foreach (var field in fields)
            Assert.That(column.GetProperty(field).ValueKind, Is.EqualTo(JsonValueKind.Null), field);

        Assert.That(column.TryGetProperty("unavailable", out var unavailable), Is.True, "unavailable");
        Assert.That(unavailable.GetProperty("fields").EnumerateArray().Select(f => f.GetString()), Is.EqualTo(fields));
        Assert.That(unavailable.GetProperty("reason").GetString(), Does.Contain(reason).And.Contain("SQL Server's error: "));
    }

    private static bool TypeExists(string type)
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM sys.types WHERE name = @type;";
        cmd.Parameters.AddWithValue("@type", type);
        return (int)cmd.ExecuteScalar()! > 0;
    }

    private static void Execute(string sql)
    {
        using var conn = new SqlConnection(_db.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }
}
