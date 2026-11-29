// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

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
    [TestCase(20_000L, false, 4_500L, TestName = "20,000 rows, fixed rule: 500 + 20%")]
    [TestCase(20_000L, true, 4_473L, TestName = "20,000 rows, dynamic rule: SQRT(20,000,000) rounded up")]
    [TestCase(1_000_000_000L, true, 1_000_000L, TestName = "A billion rows, dynamic rule: SQRT(10^12)")]
    public void AutoUpdateThreshold_FollowsTheDocumentedRule(long rows, bool dynamic, long expected) =>
        Assert.That(SchemaReader.AutoUpdateThreshold(rows, dynamic), Is.EqualTo(expected));

    [TestCase(150, false, false, 150)]
    [TestCase(170, false, false, 170)]
    [TestCase(150, true, false, 70)]
    [TestCase(160, false, true, 70)]
    [TestCase(110, false, false, 70)]
    public void CardinalityEstimator_FollowsTheCompatibilityLevelUnlessOverridden(
        int compatibilityLevel, bool legacy, bool traceFlag9481, int expected) =>
        Assert.That(SchemaReader.CardinalityEstimator(compatibilityLevel, legacy, traceFlag9481).Model,
            Is.EqualTo(expected));

    [Test]
    public void CardinalityEstimator_SaysWhyItIsLegacy()
    {
        var (_, reason) = SchemaReader.CardinalityEstimator(150, true, false);

        Assert.That(reason, Does.Contain("LEGACY_CARDINALITY_ESTIMATION"));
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
}
