// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Data.SqlTypes;
using Elekto.Mcp.Sql.Data;

namespace Elekto.Mcp.Sql.Tests;

/// <summary>
/// The rules get_table_statistics and get_optimizer_settings add to what SQL Server reports, checked
/// against the values Microsoft documents, with no server involved.
/// </summary>
[TestFixture]
public class StatisticsRulesTests
{
    [TestCase(0L, true, 500L, TestName = "Empty table: 500")]
    [TestCase(500L, true, 500L, TestName = "500 rows: 500")]
    [TestCase(400L, false, 500L, TestName = "400 rows, fixed rule: 500")]
    [TestCase(1_000L, true, 700L, TestName = "1,000 rows: MIN(700, 1000)")]
    [TestCase(1_003L, false, 700L, TestName = "1,003 rows, fixed rule: 700.6 rounded down")]
    [TestCase(1_003L, true, 700L, TestName = "1,003 rows, dynamic rule: MIN(700.6, 1001.5) rounded down")]
    [TestCase(20_000L, false, 4_500L, TestName = "20,000 rows, fixed rule: 500 + 20%")]
    [TestCase(20_000L, true, 4_472L, TestName = "20,000 rows, dynamic rule: SQRT(20,000,000) rounded down")]
    [TestCase(50_000L, true, 7_071L, TestName = "50,000 rows, dynamic rule: SQRT(50,000,000) rounded down")]
    [TestCase(1_000_000_000L, true, 1_000_000L, TestName = "A billion rows, dynamic rule: SQRT(10^12)")]
    public void AutoUpdateThreshold_FollowsTheDocumentedRule(long rows, bool dynamic, long expected) =>
        Assert.That(SchemaReader.AutoUpdateThreshold(rows, dynamic), Is.EqualTo(expected));

    [TestCase(4_000L, 472L, false, TestName = "Below the threshold: counts down")]
    [TestCase(4_472L, 0L, true, TestName = "At the threshold: due")]
    [TestCase(5_000L, 0L, true, TestName = "Past the threshold: due, nothing left")]
    public void AutoUpdateCountdown_CountsDownToTheThreshold(long modifications, long remaining, bool due)
    {
        var countdown = SchemaReader.AutoUpdateCountdown(
            4_472, modifications, autoUpdate: true, noRecompute: false, hypothetical: false);

        Assert.Multiple(() =>
        {
            Assert.That(countdown.Remaining, Is.EqualTo(remaining));
            Assert.That(countdown.Due, Is.EqualTo(due));
        });
    }

    [TestCase(false, false, false, TestName = "AUTO_UPDATE_STATISTICS OFF")]
    [TestCase(true, true, false, TestName = "NORECOMPUTE")]
    [TestCase(true, false, true, TestName = "Statistic of a hypothetical index")]
    public void AutoUpdateCountdown_WhereNoUpdateCanCome_CountsNothingAndIsNeverDue(
        bool autoUpdate, bool noRecompute, bool hypothetical)
    {
        var countdown = SchemaReader.AutoUpdateCountdown(4_472, 5_000, autoUpdate, noRecompute, hypothetical);

        Assert.Multiple(() =>
        {
            Assert.That(countdown.Remaining, Is.Null);
            Assert.That(countdown.Due, Is.False);
        });
    }

    [Test]
    public void AutoUpdateCountdown_WithoutAThreshold_SaysNothing()
    {
        var countdown = SchemaReader.AutoUpdateCountdown(
            null, 300, autoUpdate: true, noRecompute: false, hypothetical: false);

        Assert.Multiple(() =>
        {
            Assert.That(countdown.Remaining, Is.Null);
            Assert.That(countdown.Due, Is.Null);
        });
    }

    [Test]
    public void StatisticsPolicyNotes_SayNothingForTheDefaults() =>
        Assert.That(SchemaReader.StatisticsPolicyNotes(autoUpdate: true, autoUpdateAsync: false), Is.Empty);

    [Test]
    public void StatisticsPolicyNotes_ExplainAsynchronousUpdates() =>
        Assert.That(SchemaReader.StatisticsPolicyNotes(autoUpdate: true, autoUpdateAsync: true).Single(),
            Does.Contain("queues the update"));

    [Test]
    public void StatisticsPolicyNotes_WithAutomaticUpdatesOff_SayAsynchronousHasNothingToActOn()
    {
        var note = SchemaReader.StatisticsPolicyNotes(autoUpdate: false, autoUpdateAsync: true).Single();

        Assert.Multiple(() =>
        {
            Assert.That(note, Does.Contain("AUTO_UPDATE_STATISTICS is OFF"));
            Assert.That(note, Does.Contain("nothing to act on"));
            Assert.That(note, Does.Not.Contain("queues the update"));
        });
    }

    [TestCase(150, false, false, false, 150)]
    [TestCase(170, false, false, false, 170)]
    [TestCase(150, true, false, false, 70)]
    [TestCase(160, false, true, false, 70)]
    [TestCase(110, false, false, false, 70)]
    [TestCase(110, false, false, true, 120)]
    [TestCase(150, false, false, true, 150)]
    public void CardinalityEstimator_FollowsTheCompatibilityLevelUnlessOverridden(
        int compatibilityLevel, bool legacy, bool traceFlag9481, bool traceFlag2312, int expected) =>
        Assert.That(SchemaReader.CardinalityEstimator(compatibilityLevel, legacy, traceFlag9481, traceFlag2312).Model,
            Is.EqualTo(expected));

    [Test]
    public void CardinalityEstimator_SaysWhyItIsLegacy()
    {
        var (_, reason) = SchemaReader.CardinalityEstimator(150, true, false, false);

        Assert.That(reason, Does.Contain("LEGACY_CARDINALITY_ESTIMATION"));
    }

    [Test]
    public void CardinalityEstimator_WithTraceFlag2312BesideALegacySetting_SaysSo()
    {
        var (_, reason) = SchemaReader.CardinalityEstimator(150, true, false, true);

        Assert.That(reason, Does.Contain("2312"));
    }

    [Test]
    public void ScopedValue_OnAReadableSecondary_UsesTheSecondaryValueWhereOneIsSet()
    {
        var scoped = new List<Dictionary<string, object?>>
        {
            new() { ["name"] = "MAXDOP", ["value"] = 0, ["value_for_secondary"] = 4 },
            new() { ["name"] = "LEGACY_CARDINALITY_ESTIMATION", ["value"] = 1, ["value_for_secondary"] = null }
        };

        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.ScopedValue(scoped, "MAXDOP", readableSecondary: true), Is.EqualTo(4));
            Assert.That(SchemaReader.ScopedValue(scoped, "MAXDOP", readableSecondary: false), Is.EqualTo(0));
            // NULL means the secondary follows the primary.
            Assert.That(SchemaReader.ScopedValue(scoped, "LEGACY_CARDINALITY_ESTIMATION", readableSecondary: true),
                Is.EqualTo(1));
            Assert.That(SchemaReader.ScopedValue(scoped, "PARAMETER_SNIFFING", readableSecondary: true), Is.Null);
        });
    }

    [Test]
    public void QueryStoreReadOnlyCauses_ReadEveryBitOfTheMap()
    {
        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.QueryStoreReadOnlyCauses(0), Is.Empty);
            Assert.That(SchemaReader.QueryStoreReadOnlyCauses(65536), Is.EqualTo(new[] { "Query Store reached max_storage_size_mb" }));
            Assert.That(SchemaReader.QueryStoreReadOnlyCauses(65536 | 1), Has.Count.EqualTo(2));
            // A bit the documentation does not name adds nothing.
            Assert.That(SchemaReader.QueryStoreReadOnlyCauses(16), Is.Empty);
        });
    }

    [Test]
    public void QueryStoreNotes_ReadOnly_NameEachCause()
    {
        var queryStore = new Dictionary<string, object?>
        {
            ["actual_state"] = "READ_ONLY",
            ["desired_state"] = "READ_WRITE",
            ["readonly_reason"] = 65536 | 131072,
            ["current_storage_size_mb"] = null,
            ["max_storage_size_mb"] = null,
            ["size_based_cleanup_mode"] = "AUTO"
        };

        var note = SchemaReader.QueryStoreNotes(queryStore).First(n => n.StartsWith("Query Store is READ_ONLY"));

        Assert.Multiple(() =>
        {
            Assert.That(note, Does.Contain("max_storage_size_mb"));
            Assert.That(note, Does.Contain("distinct statements"));
        });
    }

    [TestCase(new[] { 229 }, true, TestName = "Permission denied on an object: a permission error")]
    [TestCase(new[] { 300 }, true, TestName = "Server permission denied: a permission error")]
    [TestCase(new[] { -2 }, false, TestName = "Timeout: not a permission error")]
    [TestCase(new[] { 1205 }, false, TestName = "Deadlock: not a permission error")]
    public void PermissionErrors_AreToldFromTheRest(int[] numbers, bool permission) =>
        Assert.That(SqlErrorHint.IsPermission(numbers), Is.EqualTo(permission));

    [Test]
    public void UnavailableNotes_SendOnlyRefusedSectionsToThePermissions()
    {
        var denied = new SchemaReader.UnavailableSection("unused_indexes", 300, "denied", Denied: true);
        var failed = new SchemaReader.UnavailableSection("query_store", -2, "timeout", Denied: false);

        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.UnavailableNotes([denied], "needs a grant"), Is.EqualTo(new[] { "needs a grant" }));
            Assert.That(SchemaReader.UnavailableNotes([failed], "needs a grant").Single(),
                Does.Contain("other than a missing permission"));
            Assert.That(SchemaReader.UnavailableNotes([denied, failed], "needs a grant").ToList(), Has.Count.EqualTo(2));
            Assert.That(SchemaReader.UnavailableNotes([], "needs a grant"), Is.Empty);
        });
    }

    [Test]
    public void UnavailableSection_IsListedWithoutItsPermissionFlag()
    {
        var json = System.Text.Json.JsonSerializer.Serialize(
            new SchemaReader.UnavailableSection("query_store", -2, "timeout", Denied: false));

        Assert.That(json, Is.EqualTo("""{"section":"query_store","error_number":-2,"error":"timeout"}"""));
    }

    private static List<Dictionary<string, object?>> Named(params string[] names) =>
        names.Select(n => new Dictionary<string, object?> { ["name"] = n }).ToList();

    [Test]
    public void FindStatistic_PrefersTheExactName_ThenTheOnlyOneThatDiffersInCase()
    {
        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.FindStatistic(Named("IX_Price", "ix_price"), "ix_price", "[dbo].[T]")["name"],
                Is.EqualTo("ix_price"));
            Assert.That(SchemaReader.FindStatistic(Named("IX_Price", "ST_Other"), "ix_PRICE", "[dbo].[T]")["name"],
                Is.EqualTo("IX_Price"));
        });
    }

    [Test]
    public void FindStatistic_WithSeveralThatDifferOnlyInCase_NamesThemRatherThanSayingNoneExists()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => SchemaReader.FindStatistic(Named("IX_Price", "ix_price", "ST_Other"), "Ix_Price", "[dbo].[T]"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("IX_Price").And.Contain("ix_price").And.Contain("case"));
            Assert.That(ex.Message, Does.Not.Contain("ST_Other"));
        });
    }

    [Test]
    public void FindStatistic_WithNoMatch_ListsTheStatisticsThatExist()
    {
        var ex = Assert.Throws<ToolInputException>(
            () => SchemaReader.FindStatistic(Named("IX_Price", "ST_Other"), "IX_Missing", "[dbo].[T]"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("has no statistic named 'IX_Missing'"));
            Assert.That(ex.Hint, Does.Contain("IX_Price").And.Contain("ST_Other"));
        });
    }

    [Test]
    public void HistogramKeys_ReadBackAsSqlServerWouldWriteThem()
    {
        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.FormatHistogramKey(new DateTime(2026, 11, 27), "date"), Is.EqualTo("2026-11-27"));
            Assert.That(SchemaReader.FormatHistogramKey(new DateTime(2026, 11, 27, 14, 30, 0), "datetime2"),
                Is.EqualTo("2026-11-27T14:30:00"));
            Assert.That(SchemaReader.FormatHistogramKey(12.5m, "decimal"), Is.EqualTo("12.5"));
            Assert.That(SchemaReader.FormatHistogramKey(new byte[] { 0xAB, 0x01 }, "varbinary"), Is.EqualTo("0xAB01"));
            Assert.That(SchemaReader.FormatHistogramKey(true, "bit"), Is.EqualTo("1"));
            Assert.That(SchemaReader.FormatHistogramKey(null, "int"), Is.Null);
        });
    }

    [Test]
    [SetCulture("pt-BR")]
    public void DecimalKeys_KeepAllTheirDigits_AndADot()
    {
        Assert.Multiple(() =>
        {
            Assert.That(SchemaReader.FormatHistogramKey(SqlDecimal.Parse("79228162514264337593543950336"), "decimal"),
                Is.EqualTo("79228162514264337593543950336"));
            Assert.That(SchemaReader.FormatHistogramKey(SqlDecimal.Parse("0.1234567890123456789012345678901"), "decimal"),
                Is.EqualTo("0.1234567890123456789012345678901"));
            Assert.That(SchemaReader.FormatHistogramKey(12.5m, "decimal"), Is.EqualTo("12.5"));
        });
    }
}
