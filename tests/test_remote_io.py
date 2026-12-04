"""URI outputs (gs:// on Dataproc), exercised locally through Hadoop's file:// file system."""
from __future__ import annotations

import csv
import json

from src.analysis import main as analysis_main
from src.main import main
from src.remote_io import download_file, exists, is_remote, join, upload_tree
from tests.conftest import TEST_PARTITIONS
from tests.test_main import tiny_inputs  # noqa: F401  (module fixture reused)

ITERS = 3


def _uri(path) -> str:
    return "file://" + str(path).replace("\\", "/")


def _rows(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def test_is_remote_and_join():
    assert is_remote("gs://b/results") and is_remote("file:///tmp/x") and is_remote("hdfs://nn/x")
    assert not is_remote("results") and not is_remote("/data/parquet") and not is_remote(None)
    assert not is_remote("C:/Users/x")
    assert join("gs://b/results/", "6w", "/run/") == "gs://b/results/6w/run"


def test_upload_tree_and_download(spark, tmp_path):
    src = tmp_path / "src"
    (src / "sub").mkdir(parents=True)
    (src / "a.txt").write_text("A", encoding="utf-8")
    (src / "sub" / "b.txt").write_text("B", encoding="utf-8")
    dst = _uri(tmp_path / "dst")
    for _ in range(2):                       # second copy overwrites, does not nest
        copied = upload_tree(spark, str(src), dst)
    assert sorted(copied) == [dst + "/a.txt", dst + "/sub/b.txt"]
    assert (tmp_path / "dst" / "sub" / "b.txt").read_text(encoding="utf-8") == "B"
    assert not (tmp_path / "dst" / "src").exists()
    assert exists(spark, dst + "/a.txt") and not exists(spark, dst + "/missing")
    local = tmp_path / "back" / "a.txt"
    assert download_file(spark, dst + "/a.txt", str(local)) and local.read_text() == "A"
    assert not download_file(spark, dst + "/missing", str(tmp_path / "back" / "m.txt"))


def test_main_with_uri_out(spark, tiny_inputs, tmp_path):  # noqa: F811
    root, edges = tiny_inputs
    out_dir = tmp_path / "bucket" / "results" / "2w"
    common = ["--input", _uri(root / "links"), "--titles", _uri(root / "titles"),
              "--partitions", str(TEST_PARTITIONS), "--iters", str(ITERS),
              "--master", "local[2]", "--out", _uri(out_dir), "--nodes", "2", "--cores", "8"]
    res = main(common + ["--mode", "pr", "--run-label", "cloud_pr", "--explain",
                         "--save-ranks", _uri(tmp_path / "ranks")])
    run = out_dir / "cloud_pr"
    for name in ("timings.csv", "iterations_pr.csv", "plan_iteration_pr.txt", "top20_pr.csv",
                 "run_info.json"):
        assert (run / name).is_file(), name
    info = json.loads((run / "run_info.json").read_text(encoding="utf-8"))
    assert info["out"] == _uri(out_dir) + "/cloud_pr"
    assert info["timings"] == _uri(out_dir) + "/cloud_pr/timings.csv"
    assert info["nodes"] == 2 and info["cores_total"] == 8
    rows = _rows(run / "timings.csv")
    assert [r["mode"] for r in rows] == ["pr"] and rows[0]["prep_shared"] == "False"
    assert res["info"]["plans"]["pr"]["exchanges"] == 1

    # an explicit URI timings file is appended to across runs (download, append, upload)
    shared = _uri(tmp_path / "bucket" / "timings_all.csv")
    main(common + ["--mode", "ppr", "--run-label", "cloud_ppr", "--timings", shared,
                   "--save-ranks", _uri(tmp_path / "ranks")])
    main(common + ["--mode", "pr", "--run-label", "cloud_pr2", "--timings", shared])
    assert [r["label"] for r in _rows(tmp_path / "bucket" / "timings_all.csv")] == [
        "cloud_ppr", "cloud_pr2"]
    assert not (out_dir / "cloud_ppr" / "timings.csv").exists()

    # ratio ranking from the saved ranks, written to a URI
    ana_out = tmp_path / "bucket" / "results" / "2w" / "ratio"
    analysis_main(["--ranks", _uri(tmp_path / "ranks"), "--titles", _uri(root / "titles"),
                   "--partitions", str(TEST_PARTITIONS), "--out", _uri(ana_out),
                   "--master", "local[2]"])
    assert (ana_out / "top20_ratio.csv").is_file() and (ana_out / "ratio_sensitivity.md").is_file()
    assert "(67453)" in (ana_out / "top20_ppr.md").read_text(encoding="utf-8")   # --source title
    assert spark.conf.get("spark.sql.shuffle.partitions") == str(TEST_PARTITIONS)
