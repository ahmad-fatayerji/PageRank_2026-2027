"""Timing harness: results/timings.csv (one row per run and mode) and per-iteration logs.

Rule 12: data preparation (read Parquet + partition + materialise links and nodes) is
reported separately from the per-iteration times, for PR and for PPR.

Columns of timings.csv
  run_id, timestamp, label, input, mode, master, spark_version,
  nodes, executors, cores_total, partitions, n_nodes, n_links,
  prep_s        read + repartition + localCheckpoint + count of links and nodes (Graph);
  prep_shared   True when PR and PPR of the same run share that one preparation
                (mode=both): do not add prep_s twice for the run;
  init_s        build v, r = v (checkpoint) and the first sum/D job;
  iter_1..iter_20  wall time of each iteration (step + eager localCheckpoint + sum/D job);
  iters, iter_mean_s, iter_total_s,
  total_s       prep_s + init_s + iter_total_s for this mode.
"""
from __future__ import annotations

import csv
import os
from datetime import datetime, timezone

TIMING_ITERS = 20
TIMING_COLUMNS = (
    ["run_id", "timestamp", "label", "input", "mode", "master", "spark_version",
     "nodes", "executors", "cores_total", "partitions", "n_nodes", "n_links",
     "prep_s", "prep_shared", "init_s"]
    + [f"iter_{i}" for i in range(1, TIMING_ITERS + 1)]
    + ["iters", "iter_mean_s", "iter_total_s", "total_s"]
)
ITERATION_COLUMNS = ["iteration", "sum_r", "abs_err", "D", "seconds"]


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def timing_row(*, run_id: str, timestamp: str, label: str, input_path: str, mode: str,
               master: str, spark_version: str, nodes, executors, cores_total, partitions: int,
               n_nodes: int, n_links: int, prep_s: float, prep_shared: bool, init_s: float,
               iteration_seconds: list[float]) -> dict:
    """One timings.csv row. iter_k columns beyond the number of iterations are left blank."""
    secs = [float(s) for s in iteration_seconds]
    row = {"run_id": run_id, "timestamp": timestamp, "label": label, "input": input_path,
           "mode": mode, "master": master, "spark_version": spark_version,
           "nodes": nodes, "executors": executors, "cores_total": cores_total,
           "partitions": int(partitions), "n_nodes": int(n_nodes), "n_links": int(n_links),
           "prep_s": round(prep_s, 3), "prep_shared": bool(prep_shared), "init_s": round(init_s, 3)}
    for i in range(1, TIMING_ITERS + 1):
        row[f"iter_{i}"] = round(secs[i - 1], 3) if i <= len(secs) else ""
    total_iter = sum(secs)
    row.update({"iters": len(secs),
                "iter_mean_s": round(total_iter / len(secs), 3) if secs else "",
                "iter_total_s": round(total_iter, 3),
                "total_s": round(prep_s + init_s + total_iter, 3)})
    return row


def append_timings(path: str, rows: list[dict]) -> None:
    """Append rows to the timings CSV, writing the header if the file is new or empty.

    Refuses to append to a file whose header differs (would silently misalign columns).
    """
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    new = not os.path.exists(path) or os.path.getsize(path) == 0
    if not new:
        with open(path, encoding="utf-8", newline="") as fh:
            header = next(csv.reader(fh), [])
        if header != TIMING_COLUMNS:
            raise ValueError(f"{path}: existing header {header} != {TIMING_COLUMNS}")
    with open(path, "a", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=TIMING_COLUMNS, lineterminator="\n")
        if new:
            w.writeheader()
        for r in rows:
            w.writerow(r)


def write_iterations(path: str, log_entries: list[dict]) -> None:
    """Per-iteration sum(r) / D / seconds log (the rule-5 evidence) as CSV."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=ITERATION_COLUMNS, lineterminator="\n")
        w.writeheader()
        for e in log_entries:
            w.writerow({"iteration": e["iteration"], "sum_r": repr(float(e["sum_r"])),
                        "abs_err": f"{abs(1.0 - float(e['sum_r'])):.3e}",
                        "D": repr(float(e["D"])), "seconds": round(float(e["seconds"]), 3)})
