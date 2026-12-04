"""PageRank (PR) and Personalized PageRank (PPR) with the PySpark DataFrame API only.

Formula (AGENTS.md rule 2), for every page p at every iteration, with d = 0.85:

    r(p) <- (1 - d) * v(p) + d * ( sum_{u -> p} r(u) / deg(u) + v(p) * D )

where deg(u) is the out-degree of u and D is the total rank held by pages with no
outgoing link (dangling pages). That mass is redistributed according to v, so it is
never lost and sum(r) stays equal to 1.

PR and PPR share one code path and differ only in the teleport column ``v``:
  * PR : v(p) = 1/N, N = number of distinct pages that are a source or a target of a link;
  * PPR: v(source) = 1 (Nantes = 67453 by default), 0 elsewhere.

Co-partitioning (rule 7)
------------------------
* ``links(src int, dst int)`` is ``repartition(n, "src")`` + ``sortWithinPartitions("src")``;
* ``nodes(id int, deg int, v double, r double)`` is ``repartition(n, "id")`` +
  ``sortWithinPartitions("id")``;
* ``spark.sql.shuffle.partitions == n``, so the ``groupBy(dst)`` Exchange produces
  ``hashpartitioning(dst, n)``, compatible with ``nodes`` for the join back.

Both joins of an iteration (``links.src = nodes.id`` and ``nodes.id = sums.dst``) are
therefore co-partitioned with the same n and the same key type (int): the ONLY Exchange
of an iteration is ``hashpartitioning(dst, n)`` of the contribution aggregation.
Joins use explicit conditions (no renaming of dst -> id, no casts) so the planner
recognises the existing partitioning.

Lineage cut (rule 8)
--------------------
``DataFrame.localCheckpoint(eager=True)`` at every iteration. In Spark 3.5 the
checkpointed plan is a ``LogicalRDD`` that keeps the ``outputPartitioning`` and
``outputOrdering`` of the plan it materialised (checked by ``explain_iteration.py`` and
``tests/test_pagerank.py``: ``Scan ExistingRDD ... hashpartitioning(id, n), [id ASC]``),
so neither join side is re-shuffled nor re-sorted. ``links`` is also persisted with an
eager ``localCheckpoint`` (materialised once, kept in executor storage); unlike
``cache()``, its plan is a plain ``Scan ExistingRDD`` without the original
repartition Exchange underneath.

Dangling mass D
---------------
D is a scalar computed by one small aggregation job right after each checkpoint,
together with sum(r) (asserted to be 1 within 1e-9, rule 5). It is passed to the next
iteration as a literal, so it is not part of the iteration's join plan. That stats job
has its own tiny ``Exchange SinglePartition`` (global aggregate of n partial sums); it
is not part of the links/ranks plan.
"""
from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

log = logging.getLogger("pagerank")

DAMPING = 0.85
NANTES_ID = 67453
DEFAULT_ITERS = 20
SUM_TOLERANCE = 1e-9
MODES = ("pr", "ppr")


# ---------------------------------------------------------------------------- checks
def check_spark_conf(spark: SparkSession, num_partitions: int) -> None:
    """Fail loudly if the session would invalidate the no-shuffle proof (AGENTS.md section 2)."""
    aqe = spark.conf.get("spark.sql.adaptive.enabled")
    bcast = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    shuffle = spark.conf.get("spark.sql.shuffle.partitions")
    if aqe.lower() != "false":
        raise RuntimeError(f"spark.sql.adaptive.enabled must be false, got {aqe}")
    if bcast != "-1":
        raise RuntimeError(f"spark.sql.autoBroadcastJoinThreshold must be -1, got {bcast}")
    if int(shuffle) != int(num_partitions):
        raise RuntimeError(f"spark.sql.shuffle.partitions ({shuffle}) must equal "
                           f"num_partitions ({num_partitions})")


def _check_int(df: DataFrame, *cols: str) -> None:
    types = dict((f.name, f.dataType) for f in df.schema.fields)
    for c in cols:
        if not isinstance(types[c], IntegerType):
            raise TypeError(f"column {c!r} must be int (rule 7: same key type), got {types[c]}")


# ---------------------------------------------------------------------- preparation
def partition_links(links: DataFrame, n: int) -> DataFrame:
    """links(src int, dst int), hash-partitioned by src into n partitions, sorted, materialised.

    Ids are cast to int BEFORE the repartition, so the partitioning is on the int key.
    Input is expected deduplicated (src/prepare_data.py); rows with a null id are dropped.
    """
    out = (links.select(_as_int(links, "src"), _as_int(links, "dst"))
           .where(F.col("src").isNotNull() & F.col("dst").isNotNull())
           .repartition(n, "src")
           .sortWithinPartitions("src")
           .localCheckpoint(eager=True))
    _check_int(out, "src", "dst")
    assert_hash_partitioned(out, "src", n)
    return out


def _as_int(df: DataFrame, name: str):
    """Column ``name`` as int. No-op cast + alias is avoided on purpose: on an int input,
    ``cast("int").alias(name)`` becomes a redundant alias that the optimizer strips, and the
    checkpoint then reports hashpartitioning on the pre-alias attribute, which is not in its
    output; the planner would silently re-shuffle the side."""
    if isinstance(df.schema[name].dataType, IntegerType):
        return F.col(name)
    return F.col(name).cast("int").alias(name)


def assert_hash_partitioned(df: DataFrame, key: str, n: int) -> str:
    """Fail unless the executed plan of ``df`` reports hashpartitioning(<key attr>, n) on one of
    its OWN output attributes (i.e. the partitioning is usable by the next join)."""
    plan = df._jdf.queryExecution().executedPlan()
    part = plan.outputPartitioning().toString()
    output = [a.strip() for a in plan.output().mkString(",").split(",")]
    m = re.fullmatch(rf"hashpartitioning\(({re.escape(key)}#\d+), (\d+)\)", part)
    if not m or int(m.group(2)) != int(n) or m.group(1) not in output:
        raise RuntimeError(f"{key}: expected hashpartitioning({key}, {n}) on an output "
                           f"attribute {output}, got {part}")
    return part


def build_nodes(links: DataFrame, n: int) -> DataFrame:
    """nodes(id int, deg int): every page that is a source or a target of a link.

    deg is the out-degree (0 for dangling pages). Pages with no in-link are kept.
    Result is ``repartition(n, "id")`` (lazy; materialised by :func:`prepare_graph`).
    """
    ids = (links.select(F.col("src").alias("id"))
           .union(links.select(F.col("dst").alias("id")))
           .distinct())
    outdeg = links.groupBy("src").agg(F.count(F.lit(1)).cast("int").alias("deg"))
    nodes = (ids.join(outdeg, ids["id"] == outdeg["src"], "left")
             .select(F.col("id"),
                     F.coalesce(F.col("deg"), F.lit(0)).cast("int").alias("deg"))
             .repartition(n, "id"))
    return nodes


def make_v(nodes: DataFrame, mode: str, num_pages: int,
           source_id: int = NANTES_ID) -> DataFrame:
    """Add the teleport column v. PR: 1/N everywhere. PPR: 1 at ``source_id``, 0 elsewhere."""
    mode = mode.lower()
    if mode == "pr":
        v = F.lit(1.0 / num_pages)
    elif mode == "ppr":
        if nodes.where(F.col("id") == F.lit(int(source_id))).limit(1).count() == 0:
            raise ValueError(f"PPR source page {source_id} is not in the graph")
        v = F.when(F.col("id") == F.lit(int(source_id)), F.lit(1.0)).otherwise(F.lit(0.0))
    else:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    return nodes.withColumn("v", v.cast("double"))


@dataclass
class Graph:
    """Prepared, co-partitioned and materialised inputs shared by PR and PPR."""
    links: DataFrame          # (src int, dst int), hashpartitioning(src, n)
    nodes: DataFrame          # (id int, deg int), hashpartitioning(id, n)
    num_pages: int            # N
    num_links: int
    num_partitions: int
    prep_seconds: float


def prepare_graph(spark: SparkSession, links: DataFrame, num_partitions: int) -> Graph:
    """Partition and materialise links and nodes. Timed separately from the iterations (rule 12)."""
    n = int(num_partitions)
    check_spark_conf(spark, n)
    t0 = time.perf_counter()
    plinks = partition_links(links, n)
    nodes = build_nodes(plinks, n).sortWithinPartitions("id").localCheckpoint(eager=True)
    _check_int(nodes, "id", "deg")
    assert_hash_partitioned(nodes, "id", n)
    num_pages = nodes.count()
    num_links = plinks.count()
    seconds = time.perf_counter() - t0
    if num_pages == 0:
        raise ValueError("empty graph")
    log.info("prepared graph: N=%d pages, %d links, n=%d partitions in %.3fs",
             num_pages, num_links, n, seconds)
    return Graph(plinks, nodes, num_pages, num_links, n, seconds)


# ------------------------------------------------------------------------ iteration
def pagerank_step(links: DataFrame, nodes: DataFrame, dangling_mass: float,
                  d: float = DAMPING) -> DataFrame:
    """One iteration, lazy. nodes(id, deg, v, r) -> nodes(id, deg, v, r').

    The only Exchange is the groupBy(dst): both joins are co-partitioned.
    """
    pos = (nodes.where(F.col("deg") > 0)
           .select(F.col("id"), (F.col("r") / F.col("deg")).alias("c")))
    contribs = links.join(pos, links["src"] == pos["id"]).select(links["dst"], pos["c"])
    sums = contribs.groupBy("dst").agg(F.sum("c").alias("s"))
    s = F.coalesce(sums["s"], F.lit(0.0))
    v = nodes["v"]
    r_new = (F.lit(1.0 - d) * v + F.lit(d) * (s + v * F.lit(float(dangling_mass))))
    return (nodes.join(sums, nodes["id"] == sums["dst"], "left")
            .select(nodes["id"], nodes["deg"], v, r_new.alias("r")))


def rank_stats(nodes: DataFrame) -> tuple[float, float]:
    """(sum r, D = sum of r over dangling pages) in one small aggregation job."""
    row = nodes.agg(F.sum("r").alias("sum_r"),
                    F.sum(F.when(F.col("deg") == 0, F.col("r")).otherwise(F.lit(0.0)))
                    .alias("D")).collect()[0]
    return float(row["sum_r"]), float(row["D"] or 0.0)


@dataclass
class PageRankResult:
    ranks: DataFrame                      # (id int, r double), hashpartitioning(id, n)
    nodes: DataFrame                      # (id, deg, v, r) final checkpointed state
    log: list = field(default_factory=list)   # one dict per iteration
    mode: str = "pr"
    num_pages: int = 0
    num_partitions: int = 0
    prep_seconds: float = 0.0             # read/partition/materialise links + nodes
    init_seconds: float = 0.0             # build v, r = v, first stats job

    @property
    def iteration_seconds(self) -> list[float]:
        return [e["seconds"] for e in self.log]


def run_pagerank(spark: SparkSession, links: Optional[DataFrame], mode: str,
                 iters: int = DEFAULT_ITERS, num_partitions: Optional[int] = None,
                 d: float = DAMPING, source_id: int = NANTES_ID,
                 on_iteration: Optional[Callable[[int, DataFrame, dict], None]] = None,
                 graph: Optional[Graph] = None, tolerance: float = SUM_TOLERANCE) -> PageRankResult:
    """Run PR (``mode="pr"``) or PPR (``mode="ppr"``) for exactly ``iters`` iterations from r = v.

    links: raw (src, dst) DataFrame; ignored if a prepared ``graph`` is given (lets PR and
        PPR share one preparation; ``prep_seconds`` is then the graph's).
    num_partitions: n; must equal ``spark.sql.shuffle.partitions`` (defaults to it).
    on_iteration(i, step_df, entry): called after iteration i is materialised. ``step_df``
        is the exact DataFrame that was checkpointed (so ``step_df.explain()`` shows the
        plan that ran) and ``entry`` the log dict {iteration, sum_r, D, seconds}.

    Every iteration asserts |sum r - 1| < tolerance and logs it.
    """
    mode = mode.lower()
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    if graph is None:
        if num_partitions is None:
            num_partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))
        graph = prepare_graph(spark, links, num_partitions)
    n = graph.num_partitions
    if num_partitions is not None and int(num_partitions) != n:
        raise ValueError(f"num_partitions={num_partitions} but graph was prepared with {n}")
    check_spark_conf(spark, n)

    t0 = time.perf_counter()
    nodes = (make_v(graph.nodes, mode, graph.num_pages, source_id)
             .withColumn("r", F.col("v"))
             .localCheckpoint(eager=True))
    assert_hash_partitioned(nodes, "id", n)
    sum_r, dangling = rank_stats(nodes)
    _assert_sum(sum_r, 0, tolerance)
    init_seconds = time.perf_counter() - t0
    log.info("[%s] iter 0 (r = v): sum_r=%.15f D=%.6e", mode, sum_r, dangling)

    entries = []
    for i in range(1, iters + 1):
        t = time.perf_counter()
        step = pagerank_step(graph.links, nodes, dangling, d)
        new_nodes = step.localCheckpoint(eager=True)       # lineage cut + materialise
        assert_hash_partitioned(new_nodes, "id", n)        # driver-side plan check, no job
        sum_r, next_dangling = rank_stats(new_nodes)
        seconds = time.perf_counter() - t
        entry = {"iteration": i, "sum_r": sum_r, "D": dangling, "seconds": seconds}
        log.info("[%s] iter %d: sum_r=%.15f |1-sum_r|=%.2e D=%.6e %.3fs",
                 mode, i, sum_r, abs(1.0 - sum_r), dangling, seconds)
        _assert_sum(sum_r, i, tolerance)
        entries.append(entry)
        if on_iteration is not None:
            on_iteration(i, step, entry)
        nodes, dangling = new_nodes, next_dangling

    return PageRankResult(ranks=nodes.select("id", "r"), nodes=nodes, log=entries, mode=mode,
                          num_pages=graph.num_pages, num_partitions=n,
                          prep_seconds=graph.prep_seconds, init_seconds=init_seconds)


def _assert_sum(sum_r: float, iteration: int, tolerance: float) -> None:
    if not abs(sum_r - 1.0) < tolerance:
        raise AssertionError(f"iteration {iteration}: sum r = {sum_r!r}, "
                             f"|1 - sum r| = {abs(1.0 - sum_r):.3e} >= {tolerance}")
