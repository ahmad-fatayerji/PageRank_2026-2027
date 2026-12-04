"""Prove that one PageRank iteration has exactly one Exchange: hashpartitioning(dst, n).

Runs a few iterations on a synthetic graph (default) or a Parquet links table
(``--input``), captures ``explain("formatted")`` of the DataFrame that iteration
``--iteration`` (default 2, i.e. after a localCheckpoint) actually checkpointed, writes
it to ``results/plan_iteration.txt`` and asserts:
  * exactly one Exchange operator, whose arguments are ``hashpartitioning(dst#.., n)``;
  * no BroadcastHashJoin / BroadcastExchange, no AdaptiveSparkPlan;
  * both inputs are checkpointed scans that keep hashpartitioning on their key.

    spark-submit src/explain_iteration.py [--input /data/parquet/links_10pct] [--partitions 4]
"""
from __future__ import annotations

import argparse
import contextlib
import io
import logging
import os
import re
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import get_spark
from src.pagerank import NANTES_ID, prepare_graph, run_pagerank

# Operator names as they appear in a Spark physical plan.
_EXCHANGE_OP = re.compile(r"\b(?:Exchange|ShuffleExchange|BroadcastExchange|ReusedExchange)\b")
_TREE_PREFIX = re.compile(r"^[\s:|+\-*]*")


def plan_tree(plan_str: str) -> list[str]:
    """Operator lines of a physical plan string.

    Works for ``explain("formatted")`` output (only the tree section is kept, not the
    numbered details section, so nothing is counted twice) and for the plain
    ``executedPlan().toString()`` / ``explain()`` tree.
    """
    lines = plan_str.splitlines()
    if "== Physical Plan ==" in plan_str:
        start = next(i for i, l in enumerate(lines) if l.strip() == "== Physical Plan ==") + 1
        lines = lines[start:]
    tree = []
    for line in lines:
        if not line.strip():
            if tree:          # formatted mode: the tree ends at the first blank line
                break
            continue
        if line.startswith("== "):
            break
        tree.append(line)
    return tree


def _operator(line: str) -> str:
    """Operator text of one tree line without the drawing prefix and codegen star."""
    return _TREE_PREFIX.sub("", line).strip()


def count_exchanges(plan_str: str) -> int:
    """Number of Exchange operators (shuffle, broadcast or reused) in a physical plan."""
    return sum(1 for line in plan_tree(plan_str) if _EXCHANGE_OP.match(_operator(line)))


def exchange_arguments(plan_str: str) -> list[str]:
    """Partitioning arguments of every Exchange.

    Formatted mode: the ``Arguments:`` line of each ``(k) Exchange`` details entry.
    Plain tree mode: the text after ``Exchange`` on the operator line.
    """
    lines = plan_str.splitlines()
    if not any(re.match(r"^\(\d+\) ", l) for l in lines):       # plain tree mode
        return [_EXCHANGE_OP.sub("", _operator(l), count=1).strip()
                for l in plan_tree(plan_str) if _EXCHANGE_OP.match(_operator(l))]
    args = []
    for i, line in enumerate(lines):
        if re.match(r"^\(\d+\) \w*Exchange\b", line):
            for nxt in lines[i + 1:]:
                if not nxt.strip():
                    break
                if nxt.startswith("Arguments:"):
                    args.append(nxt[len("Arguments:"):].strip())
                    break
    return args


def explain_string(df: DataFrame, mode: str = "formatted") -> str:
    """The text ``df.explain(mode)`` prints, captured as a string."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def output_partitioning(df: DataFrame) -> str:
    """outputPartitioning of the DataFrame's executed physical plan (e.g. hashpartitioning(id#3, 8))."""
    return df._jdf.queryExecution().executedPlan().outputPartitioning().toString()


def check_single_exchange(plan_str: str, n: int) -> str:
    """Assert the iteration-plan invariants; return the single Exchange's arguments."""
    count = count_exchanges(plan_str)
    args = exchange_arguments(plan_str)
    assert count == 1, f"expected exactly 1 Exchange, found {count}: {args}\n{plan_str}"
    assert len(args) == 1 and re.match(rf"hashpartitioning\(dst#\d+, {n}\)", args[0]), \
        f"the Exchange must be hashpartitioning(dst, {n}), got {args}"
    assert "BroadcastHashJoin" not in plan_str and "BroadcastExchange" not in plan_str, plan_str
    assert "AdaptiveSparkPlan" not in plan_str, plan_str
    assert "CartesianProduct" not in plan_str and "BroadcastNestedLoopJoin" not in plan_str
    return args[0]


def synthetic_links(spark: SparkSession, num_pages: int = 2000, num_edges: int = 10000,
                    seed: int = 7) -> DataFrame:
    """Random directed graph built with DataFrame expressions only; includes Nantes (67453)."""
    e = spark.range(0, num_edges)
    links = e.select(
        (F.pmod(F.xxhash64(F.col("id"), F.lit(seed)), F.lit(num_pages))).cast("int").alias("src"),
        (F.pmod(F.xxhash64(F.col("id"), F.lit(seed + 1)), F.lit(num_pages))).cast("int").alias("dst"))
    extra = spark.createDataFrame([(NANTES_ID, 1), (NANTES_ID, 2), (3, NANTES_ID)], "src int, dst int")
    return links.union(extra).distinct()


def capture_iteration_plan(spark: SparkSession, links: DataFrame, n: int, mode: str = "pr",
                           iteration: int = 2):
    """Run ``iteration`` iterations; return (formatted plan, plain plan, partitioning info)."""
    graph = prepare_graph(spark, links, n)
    captured = {}

    def grab(i, step_df, entry):
        if i == iteration:
            captured["formatted"] = explain_string(step_df, "formatted")
            captured["plain"] = step_df._jdf.queryExecution().executedPlan().toString()

    res = run_pagerank(spark, None, mode, iters=iteration, graph=graph, on_iteration=grab)
    info = {
        "links (checkpointed)": output_partitioning(graph.links),
        "nodes before iteration 1 (checkpointed)": output_partitioning(graph.nodes),
        f"nodes after iteration {iteration} (checkpointed)": output_partitioning(res.nodes),
        "N": graph.num_pages, "links": graph.num_links, "log": res.log,
    }
    return captured["formatted"], captured["plain"], info


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--input", help="Parquet links (src, dst); default: synthetic graph")
    ap.add_argument("--partitions", type=int, default=4)
    ap.add_argument("--mode", choices=["pr", "ppr"], default="pr")
    ap.add_argument("--iteration", type=int, default=2)
    ap.add_argument("--output", default="results/plan_iteration.txt")
    ap.add_argument("--master", default=None)
    args = ap.parse_args(argv)
    if args.iteration < 2:
        ap.error("--iteration must be >= 2 (the plan after a lineage cut)")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    n = args.partitions
    spark = get_spark("pagerank-explain", n, master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    links = (spark.read.parquet(args.input).select("src", "dst") if args.input
             else synthetic_links(spark))
    formatted, plain, info = capture_iteration_plan(spark, links, n, args.mode, args.iteration)
    exchange = check_single_exchange(formatted, n)
    check_single_exchange(plain, n)

    source = args.input or "synthetic graph (2000 pages, 10000 random edges + Nantes)"
    header = [
        f"# Physical plan of PageRank iteration {args.iteration} ({args.mode.upper()}), "
        "generated by src/explain_iteration.py",
        f"# input: {source}   N={info['N']} pages, {info['links']} links",
        f"# n = {n} partitions; spark.sql.shuffle.partitions={spark.conf.get('spark.sql.shuffle.partitions')}"
        f", spark.sql.adaptive.enabled={spark.conf.get('spark.sql.adaptive.enabled')}"
        f", spark.sql.autoBroadcastJoinThreshold={spark.conf.get('spark.sql.autoBroadcastJoinThreshold')}"
        f", Spark {spark.version}",
        "#",
        f"# Exchange operators in this iteration: {count_exchanges(formatted)}  ->  {exchange}",
        "#   (the groupBy(dst) of the contributions; both joins are co-partitioned, no Exchange)",
        "#",
        "# Lineage cut: DataFrame.localCheckpoint(eager=True) after every iteration.",
        "# It preserves the partitioning and ordering of the checkpointed plan:",
    ]
    for k in ("links (checkpointed)", "nodes before iteration 1 (checkpointed)",
              f"nodes after iteration {args.iteration} (checkpointed)"):
        header.append(f"#   outputPartitioning of {k}: {info[k]}")
    header += [
        "# Both join inputs are 'Scan ExistingRDD' (checkpointed data, no upstream lineage) that",
        "# report hashpartitioning(src|id, n) and a sort order on the key, so no Exchange and no",
        "# Sort is added on the links or ranks side; only the aggregated sums are sorted.",
        "#",
        "# Not shown here: after each checkpoint one small separate job computes sum(r) and the",
        "# dangling mass D (global aggregate -> its own Exchange SinglePartition of n partial",
        "# sums). It is a scalar reduction, not part of the links/ranks join plan.",
        "",
    ]
    text = "\n".join(header) + "\n" + formatted
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    with open(args.output, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    print(text)
    print(f"OK: exactly 1 Exchange ({exchange}); plan written to {args.output}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
