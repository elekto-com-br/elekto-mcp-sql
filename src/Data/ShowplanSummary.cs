// Copyright (c) 2026 Elekto Produtos Financeiros. Licensed under the GNU General Public License v3.0 (GPL-3.0).
// This software is provided "as is", without warranty of any kind. Use at your own risk.
// See the LICENSE file for the full license text.

using System.Globalization;
using System.Text;
using System.Xml;
using System.Xml.Linq;

namespace Elekto.Mcp.Sql.Data;

/// <summary>
/// The part of a showplan a reader acts on, out of an XML document that can run to hundreds of
/// thousands of characters.
/// </summary>
/// <remarks>
/// <para>
/// Most of a plan's XML is lists of output columns and defined values, repeated at every operator.
/// What decides whether a plan is good is a few attributes per operator (what it reads, how, how many
/// rows the optimizer expected and what it cost) and a few elements per statement: the parameter values
/// it was compiled for, the statistics it used, the warnings, the missing indexes. That is what this
/// keeps.
/// </para>
/// <para>
/// When a plan has more operators than asked for, the costliest are kept together with every operator
/// above them, so the tree still reads from the root down; the warnings of every operator still reach the
/// statement. Fields absent from an operator or a statement were absent from the plan, or are of the kinds
/// this leaves out: output columns, defined values, and sort or grouping keys.
/// </para>
/// <para>
/// A Query Store plan is the estimated plan, so nothing measured at run time is in it. The statements read
/// are the simple ones, the conditions of IF and WHILE, and each operation of a cursor.
/// </para>
/// </remarks>
internal static class ShowplanSummary
{
    private static readonly XNamespace Ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";

    private const int MaxStatements = 20;
    private const int TextLength = 500;
    private const int PredicateLength = 200;

    /// <summary>Children of a RelOp that describe it rather than being the operator's own element.</summary>
    private static readonly HashSet<string> NonDetailElements =
        ["OutputList", "Warnings", "MemoryFractions", "RunTimeInformation", "RunTimePartitionSummary", "InternalInfo"];

    private static readonly string[] StatisticsColumns =
        ["table", "statistics", "last_update", "modification_count", "sampling_percent"];

    /// <summary>[Database].[Schema].[Table].[Column] AS [alias].[Column], as plans write a column with an alias.</summary>
    private static readonly System.Text.RegularExpressions.Regex AliasedColumn = new(
        @"\[[^\]]+\]\.\[[^\]]+\]\.\[[^\]]+\]\.\[[^\]]+\] as (\[[^\]]+\]\.\[[^\]]+\])",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    /// <summary>[Database].[Schema].[Table].[Column], as plans write a column without an alias.</summary>
    private static readonly System.Text.RegularExpressions.Regex QualifiedColumn = new(
        @"\[[^\]]+\]\.\[[^\]]+\]\.(\[[^\]]+\]\.\[[^\]]+\])",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    public static Dictionary<string, object?> Summarize(string planXml, int maxOperators)
    {
        var statements = new List<(XElement Statement, XElement? Plan, XElement? CursorOperation)>();
        foreach (var element in Load(planXml).Descendants())
        {
            if (element.Name == Ns + "StmtSimple")
                statements.Add((element, element.Element(Ns + "QueryPlan"), null));
            else if (element.Name == Ns + "StmtCond")
                // An IF or a WHILE: its plan is the condition's, and the statements it guards come as statements of their own.
                statements.Add((element, element.Element(Ns + "Condition")?.Element(Ns + "QueryPlan"), null));
            else if (element.Name == Ns + "StmtCursor")
            {
                // A cursor has a plan per operation: the query that fills it, the one that fetches from it.
                var operations = element.Element(Ns + "CursorPlan")?.Elements(Ns + "Operation").ToList() ?? [];
                if (operations.Count == 0) statements.Add((element, null, null));
                foreach (var operation in operations)
                    statements.Add((element, operation.Element(Ns + "QueryPlan"), operation));
            }
        }

        var result = new Dictionary<string, object?>
        {
            ["statement_count"] = statements.Count,
            ["statements_truncated"] = statements.Count > MaxStatements,
            ["statements"] = statements.Take(MaxStatements)
                .Select(s => Statement(s.Statement, s.Plan, s.CursorOperation, maxOperators)).ToList()
        };
        if (statements.Count == 0)
            result["note"] = "The plan holds none of the statements this summary reads: a simple statement, the "
                             + "condition of an IF or WHILE, or a cursor.";
        return result;
    }

    private static XDocument Load(string xml)
    {
        using var text = new StringReader(xml);
        using var reader = XmlReader.Create(text, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit });
        return XDocument.Load(reader);
    }

    private static Dictionary<string, object?> Statement(
        XElement statement, XElement? plan, XElement? cursorOperation, int maxOperators)
    {
        var text = (string?)statement.Attribute("StatementText");
        var result = new Dictionary<string, object?>
        {
            ["statement_text"] = Truncate(text?.Trim(), TextLength),
            ["statement_text_length"] = text?.Length,
            ["statement_type"] = (string?)statement.Attribute("StatementType"),
            ["cursor_operation"] = (string?)cursorOperation?.Attribute("OperationType"),
            ["cursor_type"] = (string?)cursorOperation?.Parent?.Attribute("CursorActualType"),
            ["estimated_rows"] = Number(statement, "StatementEstRows"),
            ["estimated_cost"] = Number(statement, "StatementSubTreeCost", 4),
            ["optimization_level"] = (string?)statement.Attribute("StatementOptmLevel"),
            ["early_abort_reason"] = (string?)statement.Attribute("StatementOptmEarlyAbortReason"),
            ["cardinality_estimation_model"] = Integer(statement, "CardinalityEstimationModelVersion"),
            ["query_hash"] = (string?)statement.Attribute("QueryHash"),
            ["query_plan_hash"] = (string?)statement.Attribute("QueryPlanHash")
        };

        var dispatcher = statement.Name == Ns + "StmtSimple" ? statement.Descendants(Ns + "Dispatcher").FirstOrDefault() : null;
        if (dispatcher is not null) result["parameter_sensitive_predicates"] = Dispatcher(dispatcher);

        result["has_plan"] = plan is not null;
        if (plan is null) return Compact(result);

        // A compiled plan names its degree of parallelism only sometimes; whether an operator runs in parallel it always says.
        result["parallel_plan"] = plan.Descendants(Ns + "RelOp").Any(r => (string?)r.Attribute("Parallel") is "1" or "true");
        result["degree_of_parallelism"] = Integer(plan, "DegreeOfParallelism");
        result["non_parallel_plan_reason"] = (string?)plan.Attribute("NonParallelPlanReason");
        result["query_variant_id"] = Integer(plan, "QueryVariantID");
        result["memory_grant_kb"] = Attributes(plan.Element(Ns + "MemoryGrantInfo"));
        result["compile"] = Compact(new Dictionary<string, object?>
        {
            ["time_ms"] = Integer(plan, "CompileTime"),
            ["cpu_ms"] = Integer(plan, "CompileCPU"),
            ["memory_kb"] = Integer(plan, "CompileMemory"),
            ["cached_plan_size_kb"] = Integer(plan, "CachedPlanSize")
        });
        result["parameters"] = plan.Element(Ns + "ParameterList")?.Elements(Ns + "ColumnReference")
            .Select(c => Compact(new Dictionary<string, object?>
            {
                ["name"] = (string?)c.Attribute("Column"),
                ["type"] = (string?)c.Attribute("ParameterDataType"),
                ["compiled_value"] = (string?)c.Attribute("ParameterCompiledValue"),
                ["runtime_value"] = (string?)c.Attribute("ParameterRuntimeValue")
            }))
            .ToList();
        // A plan can load dozens of statistics; as rows of values under one header they cost a third of what the
        // same entries cost as objects.
        var statistics = plan.Element(Ns + "OptimizerStatsUsage")?.Elements(Ns + "StatisticsInfo")
            .Select(s => new object?[]
            {
                $"{(string?)s.Attribute("Schema")}.{(string?)s.Attribute("Table")}",
                (string?)s.Attribute("Statistics"),
                (string?)s.Attribute("LastUpdate"),
                Integer(s, "ModificationCount"),
                Number(s, "SamplingPercent")
            })
            .ToList();
        if (statistics is { Count: > 0 })
        {
            result["statistics_columns"] = StatisticsColumns;
            result["statistics_used"] = statistics;
        }
        result["warnings"] = Warnings(plan.Element(Ns + "Warnings"));
        result["missing_indexes"] = MissingIndexes(plan);

        var root = plan.Element(Ns + "RelOp");
        if (root is not null) AddOperators(result, root, maxOperators);

        return Compact(result);
    }

    private sealed class Operator
    {
        public required int Id { get; init; }
        public int? Parent { get; init; }
        public double OwnCost { get; set; }
        public required Dictionary<string, object?> Fields { get; init; }
        public required List<Dictionary<string, object?>> Warnings { get; init; }
    }

    /// <summary>
    /// The operators in tree order, each with its parent and depth. Its own cost is its subtree's cost less
    /// its children's, which is what SSMS shows as the operator's percentage.
    /// </summary>
    private static void AddOperators(Dictionary<string, object?> result, XElement root, int maxOperators)
    {
        var operators = new List<Operator>();
        // Walked with a stack of its own: a plan nests an operator inside each of its parents, and a deep one
        // must not exhaust the thread's stack.
        var pending = new Stack<(XElement RelOp, int? Parent, int Depth)>();
        pending.Push((root, null, 0));
        while (pending.Count > 0)
        {
            var (relOp, parent, depth) = pending.Pop();
            var children = ChildOperators(relOp).ToList();
            var subtree = Number(relOp, "EstimatedTotalSubtreeCost", 6) ?? 0;
            var childCost = children.Sum(c => Number(c, "EstimatedTotalSubtreeCost", 6) ?? 0);
            var op = Describe(relOp, parent, depth, operators.Count);
            op.OwnCost = Math.Max(0, subtree - childCost);
            operators.Add(op);
            for (var i = children.Count - 1; i >= 0; i--) pending.Push((children[i], op.Id, depth + 1));
        }

        // The own costs add up to the root's subtree cost, except where a row goal makes a child cost more than
        // its parent; against their sum the shares still add up to 100.
        var total = operators.Sum(o => o.OwnCost);
        var keep = operators.Select(o => o.Id).ToHashSet();
        if (operators.Count > maxOperators)
        {
            var byId = new Dictionary<int, Operator>();
            foreach (var o in operators) byId.TryAdd(o.Id, o);

            keep = operators.OrderByDescending(o => o.OwnCost).Take(maxOperators).Select(o => o.Id).ToHashSet();
            foreach (var id in keep.ToList())
            {
                var parent = byId[id].Parent;
                while (parent is not null && keep.Add(parent.Value)) parent = byId[parent.Value].Parent;
            }
        }

        var shown = operators.Where(o => keep.Contains(o.Id)).Select(o =>
        {
            o.Fields["cost_percent"] = total > 0 ? Math.Round(100 * o.OwnCost / total, 1) : null;
            return Compact(o.Fields);
        }).ToList();

        result["operators_total"] = operators.Count;
        result["operators_shown"] = shown.Count;
        result["operators"] = shown;

        // The engine writes most warnings on the operator they concern (a join without a predicate, a column without
        // statistics); they join the statement's list with its node_id, so that the operator limit cannot hide one.
        if (result["warnings"] is List<Dictionary<string, object?>> warnings)
            foreach (var o in operators)
            foreach (var w in o.Warnings)
            {
                var warning = new Dictionary<string, object?> { ["node_id"] = o.Id };
                foreach (var (key, value) in w) warning[key] = value;
                warnings.Add(warning);
            }
    }

    /// <summary>The RelOps directly under this one, however deep the operator's own elements nest them.</summary>
    private static IEnumerable<XElement> ChildOperators(XElement relOp)
    {
        var pending = new Stack<XElement>(relOp.Elements().Reverse());
        while (pending.Count > 0)
        {
            var element = pending.Pop();
            if (element.Name == Ns + "RelOp")
            {
                yield return element;
                continue;
            }
            foreach (var child in element.Elements().Reverse()) pending.Push(child);
        }
    }

    private static Operator Describe(XElement relOp, int? parent, int depth, int position)
    {
        var id = (int?)Integer(relOp, "NodeId") ?? -1 - position;
        var executions = 1 + (Number(relOp, "EstimateRebinds") ?? 0) + (Number(relOp, "EstimateRewinds") ?? 0);
        var physical = (string?)relOp.Attribute("PhysicalOp");
        var logical = (string?)relOp.Attribute("LogicalOp");
        var fields = new Dictionary<string, object?>
        {
            ["node_id"] = id,
            ["parent_id"] = parent,
            ["depth"] = depth,
            ["physical_op"] = physical,
            // Only when it says something more, as "Inner Join" under "Nested Loops" does.
            ["logical_op"] = logical == physical ? null : logical,
            ["est_rows"] = Number(relOp, "EstimateRows"),
            ["est_rows_read"] = Number(relOp, "EstimatedRowsRead"),
            ["table_rows"] = Number(relOp, "TableCardinality"),
            ["est_executions"] = executions > 1 ? Math.Round(executions, 2) : null,
            ["parallel"] = (string?)relOp.Attribute("Parallel") is "1" or "true" ? true : null,
            ["execution_mode"] = (string?)relOp.Attribute("EstimatedExecutionMode") == "Batch" ? "Batch" : null
        };

        var detail = relOp.Elements().FirstOrDefault(e => !NonDetailElements.Contains(e.Name.LocalName));
        if (detail is not null)
        {
            var target = detail.Element(Ns + "Object");
            if (target is not null)
            {
                fields["object"] = string.Join(".", new[] { "Schema", "Table", "Index" }
                    .Select(a => (string?)target.Attribute(a)).Where(v => v is not null));
                fields["alias"] = (string?)target.Attribute("Alias");
            }

            if (detail.Name.LocalName is "IndexScan" or "TableScan")
            {
                var seek = detail.Element(Ns + "SeekPredicates");
                fields["access"] = (string?)detail.Attribute("Lookup") is "1" or "true" ? "lookup"
                    : seek is not null ? "seek"
                    : "scan";
                fields["seek_predicate"] = seek is null
                    ? null
                    : SeekPredicate(seek.Descendants().Where(e => e.Name.LocalName is "SeekPredicateNew" or "SeekPredicate"));
            }
            else if (detail.Element(Ns + "SeekPredicateNew") is not null)
            {
                // An index spool builds an index on these keys and seeks it, and an update can seek too.
                fields["seek_predicate"] = SeekPredicate(detail.Elements(Ns + "SeekPredicateNew"));
            }

            // A hash join keeps its condition as a probe residual, a merge join as a residual.
            var predicate = detail.Element(Ns + "Predicate") ?? detail.Element(Ns + "ProbeResidual") ?? detail.Element(Ns + "Residual");
            fields["predicate"] = Truncate(
                ShortenNames(predicate?.Descendants(Ns + "ScalarOperator").FirstOrDefault()?.Attribute("ScalarString")?.Value),
                PredicateLength);
            fields["join_keys"] = JoinKeys(detail);
        }

        var warnings = Warnings(relOp.Element(Ns + "Warnings"));
        if (warnings.Count > 0) fields["warnings"] = warnings.Select(w => w["type"]).ToList();

        return new Operator { Id = id, Parent = parent, Fields = fields, Warnings = warnings };
    }

    /// <summary>
    /// The seek written as comparisons: [ReferenceDate] = [@d] AND [Code] &gt;= N'A'. Each group (a SeekPredicateNew)
    /// is one seek whose bounds all hold; several groups are separate seeks, as for an IN list, so they read as OR.
    /// </summary>
    private static string? SeekPredicate(IEnumerable<XElement> groups)
    {
        var seeks = new List<string>();
        foreach (var group in groups)
        {
            var parts = new List<string>();
            foreach (var bound in group.Descendants().Where(e => e.Name.LocalName is "Prefix" or "StartRange" or "EndRange"))
            {
                var comparison = (string?)bound.Attribute("ScanType") switch
                {
                    "EQ" => "=",
                    "GE" => ">=",
                    "GT" => ">",
                    "LE" => "<=",
                    "LT" => "<",
                    var other => other ?? "?"
                };
                var columns = bound.Element(Ns + "RangeColumns")?.Elements(Ns + "ColumnReference")
                    .Select(c => (string?)c.Attribute("Column") ?? "?").ToList() ?? [];
                var values = bound.Element(Ns + "RangeExpressions")?.Elements(Ns + "ScalarOperator")
                    .Select(s => ShortenNames((string?)s.Attribute("ScalarString")) ?? "?").ToList() ?? [];
                for (var i = 0; i < columns.Count; i++)
                    parts.Add($"{columns[i]} {comparison} {(i < values.Count ? values[i] : "?")}");
            }
            if (parts.Count > 0) seeks.Add(string.Join(" AND ", parts.Distinct()));
        }

        var distinct = seeks.Distinct().ToList();
        if (distinct.Count == 0) return null;
        return Truncate(
            distinct.Count == 1
                ? distinct[0]
                : string.Join(" OR ", distinct.Select(s => s.Contains(" AND ", StringComparison.Ordinal) ? $"({s})" : s)),
            PredicateLength);
    }

    /// <summary>The columns a hash or merge join matches, in pairs: [i].[Id] = [d].[ItemId].</summary>
    private static string? JoinKeys(XElement detail)
    {
        var (left, right) = detail.Element(Ns + "HashKeysProbe") is not null
            ? (detail.Element(Ns + "HashKeysBuild"), detail.Element(Ns + "HashKeysProbe"))
            : (detail.Element(Ns + "OuterSideJoinColumns"), detail.Element(Ns + "InnerSideJoinColumns"));
        if (left is null || right is null) return null;

        static List<string> Columns(XElement holder) => holder.Elements(Ns + "ColumnReference").Select(c =>
        {
            var column = (string?)c.Attribute("Column") ?? "?";
            var owner = (string?)c.Attribute("Alias") ?? (string?)c.Attribute("Table");
            return owner is null ? $"[{column}]" : $"{owner}.[{column}]";
        }).ToList();

        var pairs = Columns(left).Zip(Columns(right), (l, r) => $"{l} = {r}").ToList();
        return pairs.Count == 0 ? null : Truncate(string.Join(" AND ", pairs), PredicateLength);
    }

    /// <summary>
    /// The warnings of a statement or an operator. Some are attributes of the Warnings element
    /// (NoJoinPredicate, UnmatchedIndexes); the rest are elements with details of their own.
    /// </summary>
    private static List<Dictionary<string, object?>> Warnings(XElement? warnings)
    {
        var list = new List<Dictionary<string, object?>>();
        if (warnings is null) return list;

        foreach (var flag in warnings.Attributes().Where(a => a.Value is "1" or "true"))
            list.Add(new Dictionary<string, object?> { ["type"] = flag.Name.LocalName });

        foreach (var element in warnings.Elements())
        {
            var warning = new Dictionary<string, object?> { ["type"] = element.Name.LocalName };
            foreach (var attribute in element.Attributes())
                warning[SnakeCase(attribute.Name.LocalName)] = Truncate(ShortenNames(attribute.Value), PredicateLength);

            var columns = element.Descendants(Ns + "ColumnReference")
                .Select(c => string.Join(".", new[] { "Table", "Column" }
                    .Select(a => (string?)c.Attribute(a)).Where(v => v is not null)))
                .Where(c => c.Length > 0)
                .Distinct()
                .ToList();
            if (columns.Count > 0) warning["columns"] = columns;
            list.Add(warning);
        }

        return list;
    }

    private static List<Dictionary<string, object?>> MissingIndexes(XElement plan)
    {
        var list = new List<Dictionary<string, object?>>();
        foreach (var group in plan.Element(Ns + "MissingIndexes")?.Elements(Ns + "MissingIndexGroup") ?? [])
        foreach (var index in group.Elements(Ns + "MissingIndex"))
        {
            List<string?> Columns(string usage) => index.Elements(Ns + "ColumnGroup")
                .Where(g => (string?)g.Attribute("Usage") == usage)
                .SelectMany(g => g.Elements(Ns + "Column"))
                .Select(c => (string?)c.Attribute("Name"))
                .ToList();

            list.Add(Compact(new Dictionary<string, object?>
            {
                ["impact"] = Number(group, "Impact"),
                ["table"] = $"{(string?)index.Attribute("Schema")}.{(string?)index.Attribute("Table")}",
                ["equality"] = Columns("EQUALITY"),
                ["inequality"] = Columns("INEQUALITY"),
                ["include"] = Columns("INCLUDE")
            }));
        }

        return list;
    }

    /// <summary>
    /// The predicates a parameter-sensitive (SQL Server 2022) dispatcher plan chooses a variant by, with
    /// the boundaries between variants.
    /// </summary>
    private static List<Dictionary<string, object?>> Dispatcher(XElement dispatcher) =>
        dispatcher.Elements(Ns + "ParameterSensitivePredicate").Select(p => Compact(new Dictionary<string, object?>
        {
            ["low_boundary"] = Number(p, "LowBoundary"),
            ["high_boundary"] = Number(p, "HighBoundary"),
            ["statistics"] = (string?)p.Element(Ns + "StatisticsInfo")?.Attribute("Statistics"),
            ["predicate"] = Truncate(p.Element(Ns + "Predicate")?.Descendants(Ns + "ScalarOperator").FirstOrDefault()
                ?.Attribute("ScalarString")?.Value, PredicateLength)
        })).ToList();

    private static Dictionary<string, object?>? Attributes(XElement? element)
    {
        if (element is null) return null;
        var values = new Dictionary<string, object?>();
        foreach (var attribute in element.Attributes())
            values[SnakeCase(attribute.Name.LocalName)] =
                double.TryParse(attribute.Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
                    ? number
                    : attribute.Value;
        return values.Count == 0 ? null : values;
    }

    private static double? Number(XElement element, string name, int digits = 2)
    {
        var value = (string?)element.Attribute(name);
        return value is not null && double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            ? Math.Round(number, digits)
            : null;
    }

    private static long? Integer(XElement element, string name)
    {
        var value = (string?)element.Attribute(name);
        return value is not null && double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            ? (long)Math.Round(number)
            : null;
    }

    private static string? Truncate(string? value, int length) =>
        value is null || value.Length <= length ? value : value[..length] + "…";

    /// <summary>
    /// Columns as a reader writes them: [i].[Mkt] for [Db].[Feeder].[BmfBovInstrument].[Mkt] as [i].[Mkt], and
    /// [Price].[Id] for [Db].[dbo].[Price].[Id]. Plans repeat the database and schema at every column, which
    /// fills the predicate before it says anything.
    /// </summary>
    internal static string? ShortenNames(string? expression) =>
        expression is null ? null : QualifiedColumn.Replace(AliasedColumn.Replace(expression, "$1"), "$1");

    private static string SnakeCase(string name)
    {
        var builder = new StringBuilder(name.Length + 4);
        for (var i = 0; i < name.Length; i++)
        {
            if (char.IsUpper(name[i]) && i > 0 && !char.IsUpper(name[i - 1])) builder.Append('_');
            builder.Append(char.ToLowerInvariant(name[i]));
        }
        return builder.ToString();
    }

    /// <summary>Drops what the plan did not have: null fields and empty lists.</summary>
    private static Dictionary<string, object?> Compact(Dictionary<string, object?> values)
    {
        foreach (var key in values.Where(kv => kv.Value is null || kv.Value is System.Collections.ICollection { Count: 0 })
                     .Select(kv => kv.Key).ToList())
            values.Remove(key);
        return values;
    }
}
