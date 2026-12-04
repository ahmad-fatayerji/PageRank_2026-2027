"""Tests for src/analysis.py: rankings, PPR/PR ratio with an explicit threshold (rule 6)."""
from __future__ import annotations

import csv
import os

import pytest

from src.analysis import (Threshold, analyse, choose_tau, evaluate_thresholds, fetch_titles,
                          join_ranks, parse_tau, ratio_top, top_k)
from src.explain_iteration import count_exchanges
from src.pagerank import NANTES_ID, prepare_graph, run_pagerank
from tests.conftest import TEST_PARTITIONS
from tests.test_pagerank import GRAPHS, numpy_reference

ITERS = 20


@pytest.fixture(scope="module")
def ranks(spark):
    """PR and PPR (20 iterations) on the random graph, sharing one prepared graph."""
    edges = GRAPHS["random"]
    links = spark.createDataFrame(edges, "src int, dst int")
    graph = prepare_graph(spark, links, TEST_PARTITIONS)
    pr = run_pagerank(spark, None, "pr", iters=ITERS, graph=graph)
    ppr = run_pagerank(spark, None, "ppr", iters=ITERS, graph=graph)
    ref_pr = numpy_reference(edges, "pr", ITERS)
    ref_ppr = numpy_reference(edges, "ppr", ITERS)
    return graph, pr.ranks, ppr.ranks, ref_pr, ref_ppr


def test_top_k_matches_reference(ranks):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    for df, ref in ((pr, ref_pr), (ppr, ref_ppr)):
        got = top_k(df, 10)
        expected = sorted(ref, key=lambda p: (-ref[p], p))[:10]
        assert [r["id"] for r in got] == expected
        assert all(abs(r["r"] - ref[r["id"]]) < 1e-12 for r in got)


def test_join_of_pr_and_ppr_is_co_partitioned(ranks):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    a = pr.select(pr["id"], pr["r"].alias("pr"))
    b = ppr.select(ppr["id"], ppr["r"].alias("ppr"))
    plan = a.join(b, a["id"] == b["id"])._jdf.queryExecution().executedPlan().toString()
    assert count_exchanges(plan) == 0, plan
    joined = join_ranks(pr, ppr)
    rows = {r["id"]: r for r in joined.collect()}
    assert set(rows) == {p for p, v in ref_ppr.items() if v > 0}
    for p, r in rows.items():
        assert abs(r["ratio"] - ref_ppr[p] / ref_pr[p]) <= 1e-9 * r["ratio"]


def test_ratio_threshold_excludes_pages_below_tau(ranks):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    positive = sorted(v for v in ref_ppr.values() if v > 0)
    tau = (positive[len(positive) // 2] + positive[len(positive) // 2 + 1]) / 2   # strictly between
    below = {p for p, v in ref_ppr.items() if 0 < v <= tau}
    assert below, "test must exclude at least one reachable page"
    joined = join_ranks(pr, ppr)
    got = ratio_top(joined, tau, k=1000)                     # every kept page
    ids = {r["id"] for r in got}
    assert ids and not ids & below
    assert all(r["ppr"] > tau for r in got)
    expected = sorted((p for p, v in ref_ppr.items() if v > tau),
                      key=lambda p: (-ref_ppr[p] / ref_pr[p], p))
    assert [r["id"] for r in got] == expected
    # without the threshold the excluded pages do take part in the ratio ranking
    assert below <= {r["id"] for r in ratio_top(joined, 0.0, k=1000)}


def test_parse_tau_specs(ranks):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    joined = join_ranks(pr, ppr)
    n_reach = joined.count()
    assert parse_tau("10/N", 1000, n_reach) == pytest.approx(0.01)
    assert parse_tau("10/Nreach", 1000, n_reach) == pytest.approx(10 / n_reach)
    assert parse_tau("1e-4", 1000, n_reach) == pytest.approx(1e-4)
    t5 = parse_tau("top5", 1000, n_reach, joined)
    assert joined.where(joined["ppr"] > t5).count() == 5
    with pytest.raises(ValueError):
        parse_tau("ten/N", 1000, n_reach)


def test_evaluate_thresholds_counts(ranks):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    joined = join_ranks(pr, ppr)
    ths, n_reach = evaluate_thresholds(joined, ["1/N", "10/N"], graph.num_pages, k=5)
    assert n_reach == sum(v > 0 for v in ref_ppr.values())
    for t in ths:
        assert t.kept == sum(v > t.tau for v in ref_ppr.values())
        assert t.kept_mass == pytest.approx(sum(v for v in ref_ppr.values() if v > t.tau))
        assert len(t.top) == min(5, t.kept)


def _th(spec, ids, kept=100):
    return Threshold(spec, 0.0, kept=kept, top=[{"id": i} for i in ids])


def test_choose_tau_takes_smallest_stable_threshold():
    ths = [_th("1/N", range(0, 20)), _th("10/N", range(10, 30)),
           _th("100/N", range(12, 32)), _th("1000/N", range(13, 33))]
    chosen, reason = choose_tau(ths)
    assert chosen.spec == "10/N" and "18/20" in reason
    unstable = [_th("1/N", range(0, 20)), _th("10/N", range(20, 40)),
                _th("100/N", range(40, 60)), _th("1000/N", range(60, 80))]
    chosen, reason = choose_tau(unstable)
    assert chosen.spec == "100/N" and "fallback" in reason


def test_fetch_titles_one_scan(spark):
    titles = spark.createDataFrame([(1, "A"), (2, "B"), (2, "B2"), (3, "C")], "id int, title string")
    assert fetch_titles(titles, [2, 3, 99]) == {2: "B", 3: "C"}
    assert fetch_titles(None, [1]) == {}


def test_analyse_writes_tables(spark, ranks, tmp_path):
    graph, pr, ppr, ref_pr, ref_ppr = ranks
    titles = spark.createDataFrame([(NANTES_ID, "Nantes")], "id int, title string")
    res = analyse(pr, ppr, titles, graph.num_pages, str(tmp_path), k=20, source_id=NANTES_ID)
    for f in ("top20_pr", "top20_ppr", "top20_ratio"):
        assert os.path.exists(tmp_path / f"{f}.md")
        with open(tmp_path / f"{f}.csv", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        assert rows[0]["rank"] == "1"
        assert len(rows) == (min(20, res.chosen.kept) if f == "top20_ratio" else 20)
    assert res.top_ppr[0]["id"] == NANTES_ID and res.top_ppr[0]["title"] == "Nantes"
    assert all(r["ppr"] > res.chosen.tau for r in res.top_ratio)
    text = (tmp_path / "ratio_sensitivity.md").read_text(encoding="utf-8")
    assert "(chosen)" in text and "Choice of tau" in text
    assert res.chosen.spec in {"1/N", "10/N", "100/N", "1000/N"}
