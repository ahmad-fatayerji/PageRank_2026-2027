"""End-to-end test of src/main.py on a tiny graph, and of the timings CSV (rule 12)."""
from __future__ import annotations

import csv
import json

import pytest

from src.main import main
from src.pagerank import NANTES_ID
from src.timing import TIMING_COLUMNS, append_timings
from tests.conftest import TEST_PARTITIONS
from tests.test_pagerank import GRAPHS, numpy_reference

ITERS = 3


@pytest.fixture(scope="module")
def tiny_inputs(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("tiny")
    edges = GRAPHS["small"]
    spark.createDataFrame(edges, "src int, dst int").write.parquet(str(root / "links"))
    names = [(NANTES_ID, "Nantes"), (1, "One"), (2, "Two"), (3, "Three")]
    spark.createDataFrame(names, "id int, title string").write.parquet(str(root / "titles"))
    return root, edges


def _read_csv(path):
    with open(path, encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        return reader.fieldnames, list(reader)


def test_main_end_to_end(spark, tiny_inputs, tmp_path):
    root, edges = tiny_inputs
    out = tmp_path / "results"
    common = ["--input", str(root / "links"), "--titles", str(root / "titles"),
              "--partitions", str(TEST_PARTITIONS), "--iters", str(ITERS), "--master", "local[2]",
              "--out", str(out)]
    res = main(common + ["--mode", "both", "--run-label", "tiny", "--explain", "--nodes", "2"])
    run_dir = out / "tiny"

    # timings: one row per mode, shared prep, iter_k filled up to ITERS only
    header, rows = _read_csv(out / "timings.csv")
    assert header == TIMING_COLUMNS
    assert [r["mode"] for r in rows] == ["pr", "ppr"]
    n_nodes = len({u for e in edges for u in e})
    for r in rows:
        assert r["label"] == "tiny" and r["nodes"] == "2" and r["partitions"] == str(TEST_PARTITIONS)
        assert int(r["n_nodes"]) == n_nodes and int(r["n_links"]) == len(edges)
        assert r["prep_shared"] == "True" and float(r["prep_s"]) > 0
        secs = [float(r[f"iter_{i}"]) for i in range(1, ITERS + 1)]
        assert all(s > 0 for s in secs)
        assert all(r[f"iter_{i}"] == "" for i in range(ITERS + 1, 21))
        assert int(r["iters"]) == ITERS
        assert float(r["iter_total_s"]) == pytest.approx(sum(secs), abs=2e-3)
        assert float(r["total_s"]) == pytest.approx(
            float(r["prep_s"]) + float(r["init_s"]) + float(r["iter_total_s"]), abs=2e-3)
    assert rows[0]["run_id"] == rows[1]["run_id"] and rows[0]["prep_s"] == rows[1]["prep_s"]

    # per-iteration sum r log (rule 5)
    for mode in ("pr", "ppr"):
        _, it = _read_csv(run_dir / f"iterations_{mode}.csv")
        assert [int(e["iteration"]) for e in it] == list(range(1, ITERS + 1))
        assert all(abs(float(e["sum_r"]) - 1) < 1e-9 for e in it)
        plan = (run_dir / f"plan_iteration_{mode}.txt").read_text(encoding="utf-8")
        assert "Exchange operators in this iteration: 1" in plan

    # rankings match the numpy reference after ITERS steps
    ref_pr = numpy_reference(edges, "pr", ITERS)
    _, top_pr = _read_csv(run_dir / "top20_pr.csv")
    assert [int(r["id"]) for r in top_pr] == sorted(ref_pr, key=lambda p: (-ref_pr[p], p))[:20]
    _, top_ppr = _read_csv(run_dir / "top20_ppr.csv")
    assert top_ppr[0]["title"] == "Nantes"
    _, ratio = _read_csv(run_dir / "top20_ratio.csv")
    info = json.loads((run_dir / "run_info.json").read_text(encoding="utf-8"))
    assert ratio and all(float(r["ppr"]) > info["tau"]["value"] for r in ratio)
    assert info["plans"]["pr"]["exchanges"] == 1 and info["N"] == n_nodes
    assert res["analysis"].chosen is not None

    # a second run appends to the same timings file
    main(common + ["--mode", "pr", "--run-label", "tiny_pr"])
    _, rows = _read_csv(out / "timings.csv")
    assert [r["mode"] for r in rows] == ["pr", "ppr", "pr"]
    assert rows[2]["prep_shared"] == "False" and rows[2]["nodes"] == "1"
    assert not (out / "tiny_pr" / "top20_ratio.csv").exists()
    assert spark.conf.get("spark.sql.shuffle.partitions") == str(TEST_PARTITIONS)


def test_append_timings_refuses_other_header(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(ValueError):
        append_timings(str(path), [])
