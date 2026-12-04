"""Correctness and partitioning tests for src/pagerank.py (AGENTS.md rules 2-8, 10).

References (numpy, networkx) are used here only, never in src/ (rule 1).
"""
from __future__ import annotations

import pathlib
import re

import networkx as nx
import numpy as np
import pytest
from pyspark.sql import functions as F

from src.explain_iteration import (check_single_exchange, count_exchanges, exchange_arguments,
                                   explain_string, output_partitioning)
from src.pagerank import (DAMPING, NANTES_ID, SUM_TOLERANCE, assert_hash_partitioned,
                          check_spark_conf, pagerank_step, prepare_graph, rank_stats,
                          run_pagerank)
from tests.conftest import TEST_PARTITIONS

N_PART = TEST_PARTITIONS
NX_ITERS = 200          # 0.85**200 ~ 8e-15: converged to the fixed point networkx computes

# Small graph: cycle 1->2->3->1, dangling pages 4 and 7, pages with no in-link (5, 8),
# a self-loop on 6, Nantes with out-degree 2 and in-links, and one duplicated edge.
SMALL_EDGES_RAW = [
    (NANTES_ID, 1), (NANTES_ID, 2),
    (1, 2), (2, 3), (3, 1),            # cycle
    (3, 4),                            # 4 is dangling
    (2, NANTES_ID), (5, NANTES_ID),    # 5 has no in-link
    (8, 5),                            # 8 has no in-link
    (6, 6), (6, 7),                    # self-loop, 7 is dangling
    (1, 2),                            # duplicate: removed, like prepare_data.py does
]


def dedup(edges):
    return sorted(set(edges))


def random_edges(num_nodes=300, num_edges=1500, dangling_frac=0.2, seed=42):
    rng = np.random.default_rng(seed)
    ids = rng.choice(np.arange(1, 200_000), size=num_nodes, replace=False)
    ids[0] = NANTES_ID
    has_out = rng.random(num_nodes) >= dangling_frac
    has_out[0] = True
    sources = ids[has_out]
    edges = {(int(rng.choice(sources)), int(rng.choice(ids))) for _ in range(num_edges)}
    edges |= {(NANTES_ID, int(ids[1])), (int(ids[2]), NANTES_ID)}
    return sorted(edges)


GRAPHS = {"small": dedup(SMALL_EDGES_RAW), "random": random_edges()}


def numpy_reference(edges, mode, iters, d=DAMPING, source=NANTES_ID):
    """Exact same formula, from r = v, for exactly ``iters`` steps."""
    nodes = sorted({u for e in edges for u in e})
    idx = {u: i for i, u in enumerate(nodes)}
    src = np.array([idx[u] for u, _ in edges])
    dst = np.array([idx[w] for _, w in edges])
    deg = np.bincount(src, minlength=len(nodes)).astype(float)
    if mode == "pr":
        v = np.full(len(nodes), 1.0 / len(nodes))
    else:
        v = np.zeros(len(nodes))
        v[idx[source]] = 1.0
    r = v.copy()
    for _ in range(iters):
        dangling = r[deg == 0].sum()
        s = np.zeros(len(nodes))
        np.add.at(s, dst, r[src] / deg[src])
        r = (1 - d) * v + d * (s + v * dangling)
    return dict(zip(nodes, r))


def networkx_reference(edges, mode, d=DAMPING, source=NANTES_ID):
    g = nx.DiGraph()
    g.add_edges_from(edges)
    nodes = list(g.nodes)
    if mode == "pr":
        v = {u: 1.0 / len(nodes) for u in nodes}
    else:
        v = {u: (1.0 if u == source else 0.0) for u in nodes}
    return nx.pagerank(g, alpha=d, personalization=v, dangling=v, tol=1e-12, max_iter=1000)


def links_df(spark, edges):
    # Python ints become longs: prepare_graph must cast to int itself.
    return spark.createDataFrame(edges, "src long, dst long")


def to_dict(result):
    return {row["id"]: row["r"] for row in result.ranks.collect()}


@pytest.fixture(scope="module")
def graphs(spark):
    return {name: prepare_graph(spark, links_df(spark, edges), N_PART)
            for name, edges in GRAPHS.items()}


@pytest.fixture(scope="module")
def runs20(spark, graphs):
    """20-iteration PR and PPR on every test graph (the assignment's setting)."""
    return {(name, mode): run_pagerank(spark, None, mode, graph=g)
            for name, g in graphs.items() for mode in ("pr", "ppr")}


# ---------------------------------------------------------------- graph preparation
def test_nodes_and_degrees(graphs):
    g = graphs["small"]
    nodes = {r["id"]: r["deg"] for r in g.nodes.collect()}
    edges = GRAPHS["small"]
    assert set(nodes) == {u for e in edges for u in e}          # N = |src U dst|
    assert g.num_pages == len(nodes) == 9
    assert g.num_links == len(edges)
    assert nodes[4] == 0 and nodes[7] == 0                       # dangling kept with deg 0
    assert nodes[5] == 1 and nodes[8] == 1                       # no in-links, still present
    assert nodes[6] == 2 and nodes[NANTES_ID] == 2
    assert dict(g.links.dtypes) == {"src": "int", "dst": "int"}
    assert dict(g.nodes.dtypes) == {"id": "int", "deg": "int"}


def test_teleport_vectors(runs20):
    for name, edges in GRAPHS.items():
        n_pages = len({u for e in edges for u in e})
        pr_v = {r["id"]: r["v"] for r in runs20[(name, "pr")].nodes.collect()}
        ppr_v = {r["id"]: r["v"] for r in runs20[(name, "ppr")].nodes.collect()}
        assert all(abs(x - 1.0 / n_pages) < 1e-18 for x in pr_v.values())
        assert ppr_v[NANTES_ID] == 1.0
        assert sum(ppr_v.values()) == 1.0


def test_ppr_source_must_exist(spark, graphs):
    with pytest.raises(ValueError, match="not in the graph"):
        run_pagerank(spark, None, "ppr", iters=1, graph=graphs["small"], source_id=999_999)


def test_spark_conf_is_checked(spark):
    spark.conf.set("spark.sql.shuffle.partitions", str(N_PART + 1))
    try:
        with pytest.raises(RuntimeError, match="shuffle.partitions"):
            check_spark_conf(spark, N_PART)
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", str(N_PART))


# ----------------------------------------------------------------- correctness
@pytest.mark.parametrize("mode", ["pr", "ppr"])
@pytest.mark.parametrize("name", list(GRAPHS))
def test_sum_is_one(runs20, name, mode):
    res = runs20[(name, mode)]
    assert [e["iteration"] for e in res.log] == list(range(1, 21))      # exactly 20 iterations
    for e in res.log:
        assert abs(e["sum_r"] - 1.0) < SUM_TOLERANCE, e
    total = res.ranks.agg(F.sum("r")).collect()[0][0]
    assert abs(total - 1.0) < SUM_TOLERANCE


@pytest.mark.parametrize("mode", ["pr", "ppr"])
@pytest.mark.parametrize("name", list(GRAPHS))
def test_matches_numpy_exact_20_steps(runs20, name, mode):
    got = to_dict(runs20[(name, mode)])
    ref = numpy_reference(GRAPHS[name], mode, 20)
    assert set(got) == set(ref)
    err = max(abs(got[k] - ref[k]) for k in ref)
    assert err < 1e-12, f"max abs error {err:.3e}"


def test_dangling_mass_is_redistributed(runs20):
    """D is logged and is non-zero on a graph with dangling pages (mass never lost)."""
    log = runs20[("small", "pr")].log
    assert all(e["D"] > 0 for e in log)
    ppr_log = runs20[("small", "ppr")].log
    assert ppr_log[0]["D"] == 0.0                     # r = v: all mass on Nantes (deg 2)
    assert any(e["D"] > 0 for e in ppr_log)


def test_numpy_reference_differs_from_one_step_less(runs20):
    """Sanity: the 1e-12 comparison is sharp enough to detect an off-by-one iteration count."""
    got = to_dict(runs20[("small", "pr")])
    ref19 = numpy_reference(GRAPHS["small"], "pr", 19)
    assert max(abs(got[k] - ref19[k]) for k in ref19) > 1e-6


@pytest.mark.parametrize("mode", ["pr", "ppr"])
@pytest.mark.parametrize("name", list(GRAPHS))
def test_matches_networkx(spark, graphs, name, mode):
    res = run_pagerank(spark, None, mode, iters=NX_ITERS, graph=graphs[name])
    got = to_dict(res)
    ref = networkx_reference(GRAPHS[name], mode)
    assert set(got) == set(ref)
    err = max(abs(got[k] - ref[k]) for k in ref)
    assert err < 1e-9, f"max abs error vs networkx {err:.3e}"


# ----------------------------------------------------------- partitioning proof
def _iteration_plans(spark, graph, mode="pr", iters=3):
    plans = {}

    def grab(i, step_df, entry):
        plans[i] = (explain_string(step_df, "formatted"),
                    step_df._jdf.queryExecution().executedPlan().toString())

    run_pagerank(spark, None, mode, iters=iters, graph=graph, on_iteration=grab)
    return plans


@pytest.mark.parametrize("mode", ["pr", "ppr"])
def test_single_exchange(spark, graphs, mode):
    plans = _iteration_plans(spark, graphs["random"], mode)
    for i in (2, 3):                                    # after a localCheckpoint
        formatted, plain = plans[i]
        for plan in (formatted, plain):
            assert count_exchanges(plan) == 1, plan
            args = exchange_arguments(plan)
            assert len(args) == 1 and re.match(rf"hashpartitioning\(dst#\d+, {N_PART}\)", args[0])
            assert "BroadcastHashJoin" not in plan and "BroadcastExchange" not in plan
            assert "AdaptiveSparkPlan" not in plan
            check_single_exchange(plan, N_PART)
        # both join inputs are checkpointed scans that keep their hash partitioning
        assert re.search(rf"^Arguments: .*ExistingRDD, hashpartitioning\(src#\d+, {N_PART}\), "
                         rf"\[src#\d+ ASC NULLS FIRST\]$", formatted, re.M)
        assert re.search(rf"^Arguments: .*ExistingRDD, hashpartitioning\(id#\d+, {N_PART}\), "
                         rf"\[id#\d+ ASC NULLS FIRST\]$", formatted, re.M)
        assert "Scan ExistingRDD" in formatted
        assert plain.count("SortMergeJoin") == 2


@pytest.mark.parametrize("ddl", ["src int, dst int", "src long, dst long"])
def test_single_exchange_for_int_and_long_inputs(spark, ddl):
    """Parquet input is already int (no cast needed), test input is long (cast before repartition):
    both must give a co-partitioned plan."""
    g = prepare_graph(spark, spark.createDataFrame(GRAPHS["small"], ddl), N_PART)
    formatted, plain = _iteration_plans(spark, g, "pr", iters=2)[2]
    check_single_exchange(formatted, N_PART)
    check_single_exchange(plain, N_PART)


def test_partitioning_guard_rejects_unusable_partitioning(spark):
    """assert_hash_partitioned catches a checkpoint whose partitioning is not on its own output."""
    df = spark.createDataFrame(GRAPHS["small"], "src int, dst int")
    ok = df.repartition(N_PART, "src").localCheckpoint(eager=True)
    assert_hash_partitioned(ok, "src", N_PART)
    with pytest.raises(RuntimeError):
        assert_hash_partitioned(ok, "src", N_PART + 1)
    with pytest.raises(RuntimeError):
        assert_hash_partitioned(df.repartition(N_PART).localCheckpoint(eager=True), "src", N_PART)
    # Spark 3.5 pitfall (why partition_links avoids no-op casts): on an int column,
    # cast("int").alias(...) is stripped as a redundant alias and the checkpoint reports
    # hashpartitioning on the pre-alias attribute, which is not in its output.
    redundant = (df.select(F.col("src").cast("int").alias("src"), F.col("dst").cast("int").alias("dst"))
                 .where(F.col("src").isNotNull()).repartition(N_PART, "src").localCheckpoint(eager=True))
    with pytest.raises(RuntimeError):
        assert_hash_partitioned(redundant, "src", N_PART)


def test_localcheckpoint_preserves_partitioning(spark, graphs):
    g = graphs["random"]
    res = run_pagerank(spark, None, "pr", iters=2, graph=g)
    assert re.fullmatch(rf"hashpartitioning\(src#\d+, {N_PART}\)", output_partitioning(g.links))
    assert re.fullmatch(rf"hashpartitioning\(id#\d+, {N_PART}\)", output_partitioning(g.nodes))
    assert re.fullmatch(rf"hashpartitioning\(id#\d+, {N_PART}\)", output_partitioning(res.nodes))
    assert re.fullmatch(rf"hashpartitioning\(id#\d+, {N_PART}\)", output_partitioning(res.ranks))


def test_exchange_counter_detects_broken_partitioning(spark, graphs):
    """Negative control: plans that DO shuffle a join side are counted as >= 2 Exchanges."""
    g = graphs["small"]
    res = run_pagerank(spark, None, "pr", iters=1, graph=g)
    _, dangling = rank_stats(res.nodes)

    wrong_n = res.nodes.repartition(N_PART + 1, "id")            # different partition count
    as_long = res.nodes.withColumn("id", F.col("id").cast("long"))  # different key type
    unpartitioned = res.nodes.repartition(N_PART)                 # round robin
    for bad in (wrong_n, as_long, unpartitioned):
        step = pagerank_step(g.links, bad, dangling)
        for plan in (explain_string(step, "formatted"),
                     step._jdf.queryExecution().executedPlan().toString()):
            assert count_exchanges(plan) >= 2, plan
            with pytest.raises(AssertionError):
                check_single_exchange(plan, N_PART)


def test_count_exchanges_parser():
    plain = ("*(2) Project [a#1]\n+- *(2) SortMergeJoin [a#1], [b#2], Inner\n"
             "   :- Exchange hashpartitioning(a#1, 4), ENSURE_REQUIREMENTS, [plan_id=1]\n"
             "   +- BroadcastExchange HashedRelationBroadcastMode, [plan_id=2]\n")
    assert count_exchanges(plain) == 2
    assert exchange_arguments(plain)[0].startswith("hashpartitioning(a#1, 4)")
    formatted = ("== Physical Plan ==\n* Project (3)\n+- Exchange (2)\n   +- * Scan (1)\n\n\n"
                 "(1) Scan\nOutput [1]: [a#1]\n\n(2) Exchange\nInput [1]: [a#1]\n"
                 "Arguments: hashpartitioning(a#1, 4), ENSURE_REQUIREMENTS, [plan_id=3]\n\n"
                 "(3) Project\nOutput [1]: [a#1]\n")
    assert count_exchanges(formatted) == 1                 # details section not double-counted
    assert exchange_arguments(formatted) == ["hashpartitioning(a#1, 4), ENSURE_REQUIREMENTS, [plan_id=3]"]


# --------------------------------------------------------------- API restrictions
SRC = pathlib.Path(__file__).resolve().parents[1] / "src"


def test_no_rdd_or_graphframes_in_src():
    """Rule 1: DataFrame API only (grep -rn '\\.rdd\\|parallelize\\|graphframes' src/)."""
    files = sorted(SRC.rglob("*.py"))
    assert files
    offenders = []
    for path in files:
        for no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if re.search(r"\.rdd\b|parallelize|graphframes", line, re.IGNORECASE) or \
                    re.search(r"^\s*(import|from)\s+(networkx|scipy|numpy)\b", line):
                offenders.append(f"{path.name}:{no}: {line.strip()}")
    assert not offenders, offenders
