"""Ranking outputs: top-k PR, top-k PPR and the PPR/PR ratio ranking (AGENTS.md rules 6 and 13).

Everything stays in the DataFrame API: rankings are ``orderBy(...).limit(k)`` (a
TakeOrderedAndProject, only k rows reach the driver) and the titles are fetched with ONE
filtered scan of the titles table for the union of all ids that are printed.

PPR/PR ratio and the threshold tau (rule 6)
-------------------------------------------
``ratio(p) = PPR(p) / PR(p)`` measures how much more a page matters to a random surfer who
restarts at Nantes than to one who restarts anywhere. Pages with a tiny PPR can still get a
large ratio when their PR is also tiny (few, obscure in-links), so the ranking keeps only pages
with ``PPR(p) > tau``. Thresholds are written as multiples of the run's own 1/N (the average
rank of a page): ``tau = k/N`` keeps the pages that receive at least k times an average page's
share of the walks restarting at Nantes. Other specs: ``k/Nreach`` (k over the number of pages
with PPR > 0) and ``topK`` (the K pages with the largest PPR).

The default tau is chosen by a rule fixed BEFORE looking at the results
(:func:`choose_tau`): on the grid k/N, k in {1, 10, 100, 1000}, take the smallest tau whose
ratio top-20 shares at least ``STABLE_OVERLAP`` pages with the top-20 of the next (10x larger)
tau. Below that point the top-20 is still reshuffled by low-PPR pages; above it, raising tau
only discards pages without changing the answer. If no tau on the grid is stable,
``FALLBACK_TAU`` is used.

Join of PR and PPR
------------------
Both rank tables come out of :func:`src.pagerank.run_pagerank` as checkpoints that are
hash-partitioned on ``id`` with the same n, so ``pr.id = ppr.id`` is a sort-merge join with no
Exchange (only ``r`` is renamed; ``id`` is never aliased or cast). This join runs once, after
the 20 iterations; it is not part of the per-iteration proof.
"""
from __future__ import annotations

import argparse
import csv
import logging
import math
import os
import re
import sys
from dataclasses import dataclass, field
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.pagerank import DAMPING

log = logging.getLogger("analysis")

TOP_K = 20
SENSITIVITY_SPECS = ("0", "1/N", "10/N", "100/N", "1000/N", "10000/N", "10/Nreach", "top1000")
TAU_GRID = ("1/N", "10/N", "100/N", "1000/N")     # candidates for the default (choose_tau)
STABLE_OVERLAP = 15                                # of 20
FALLBACK_TAU = "100/N"
LOW_PPR_FACTOR = 10                                # "low PPR" = PPR < 10/N in the noise count

_SPEC = re.compile(r"^\s*(?:(?P<k>[0-9.eE+-]+)\s*/\s*(?P<base>N|Nreach)|top(?P<K>\d+)|(?P<abs>[0-9.eE+-]+))\s*$")


# ------------------------------------------------------------------------ rankings
def top_k(ranks: DataFrame, k: int = TOP_K, col: str = "r") -> list[dict]:
    """The k rows with the largest ``col`` (ties broken by id), as dicts. Only k rows are collected."""
    rows = ranks.orderBy(F.col(col).desc(), F.col("id").asc()).limit(k).collect()
    return [r.asDict() for r in rows]


def join_ranks(pr: DataFrame, ppr: DataFrame) -> DataFrame:
    """(id, pr, ppr, ratio) for every page with PPR > 0, materialised once.

    pr / ppr: (id, r) tables from run_pagerank, both hashpartitioning(id, n): the join is
    co-partitioned (no Exchange). ``id`` is not renamed so the partitioning stays usable.
    """
    a = pr.select(pr["id"], pr["r"].alias("pr"))
    b = ppr.select(ppr["id"], ppr["r"].alias("ppr"))
    joined = (a.join(b, a["id"] == b["id"])
              .where(b["ppr"] > 0)
              .select(a["id"], a["pr"], b["ppr"], (b["ppr"] / a["pr"]).alias("ratio")))
    return joined.localCheckpoint(eager=True)


@dataclass
class Threshold:
    spec: str
    tau: float
    kept: int = 0                 # pages with PPR > tau
    kept_mass: float = 0.0        # sum of their PPR
    top: list = field(default_factory=list)   # ratio top-k rows (dicts)


def parse_tau(spec: str, num_pages: int, num_reach: int, joined: Optional[DataFrame] = None) -> float:
    """Threshold value of a spec: 'k/N', 'k/Nreach', 'topK' (needs ``joined``) or an absolute value."""
    m = _SPEC.match(spec)
    if not m:
        raise ValueError(f"bad threshold spec {spec!r} (use k/N, k/Nreach, topK or a number)")
    if m.group("k") is not None:
        base = num_pages if m.group("base") == "N" else max(num_reach, 1)
        return float(m.group("k")) / base
    if m.group("K") is not None:
        if joined is None:
            raise ValueError("topK needs the joined ranks")
        kk = int(m.group("K"))
        if kk >= num_reach:
            return 0.0
        # (K+1)-th largest PPR: 'ppr > tau' keeps the K largest (ties aside).
        row = (joined.orderBy(F.col("ppr").desc(), F.col("id").asc()).limit(kk + 1)
               .agg(F.min("ppr").alias("t")).collect()[0])
        return float(row["t"])
    return float(m.group("abs"))


def ratio_top(joined: DataFrame, tau: float, k: int = TOP_K) -> list[dict]:
    """Ratio ranking restricted to PPR > tau (rule 6). Pages with PPR <= tau are excluded."""
    kept = joined.where(F.col("ppr") > F.lit(float(tau)))
    rows = kept.orderBy(F.col("ratio").desc(), F.col("id").asc()).limit(k).collect()
    return [r.asDict() for r in rows]


def evaluate_thresholds(joined: DataFrame, specs, num_pages: int, k: int = TOP_K) -> tuple[list[Threshold], int]:
    """Ratio top-k for every threshold spec, plus how many pages / how much PPR mass each keeps.

    Returns (thresholds, N_reach = number of pages with PPR > 0).
    """
    num_reach = joined.count()
    ths = [Threshold(s, parse_tau(s, num_pages, num_reach, joined)) for s in specs]
    aggs = []
    for i, t in enumerate(ths):
        cond = F.col("ppr") > F.lit(t.tau)
        aggs += [F.sum(F.when(cond, 1).otherwise(0)).alias(f"c{i}"),
                 F.sum(F.when(cond, F.col("ppr")).otherwise(0.0)).alias(f"m{i}")]
    row = joined.agg(*aggs).collect()[0] if ths else None       # one job for all counts
    for i, t in enumerate(ths):
        t.kept, t.kept_mass = int(row[f"c{i}"] or 0), float(row[f"m{i}"] or 0.0)
        t.top = ratio_top(joined, t.tau, k)
    return ths, num_reach


def overlap(a: list[dict], b: list[dict]) -> int:
    return len({r["id"] for r in a} & {r["id"] for r in b})


def choose_tau(ths: list[Threshold], grid=TAU_GRID, stable=STABLE_OVERLAP,
               fallback=FALLBACK_TAU) -> tuple[Threshold, str]:
    """Default tau: the smallest grid tau whose top-k overlaps the next grid tau's by >= ``stable``.

    ``stable`` is out of 20 (scaled down when fewer pages pass, e.g. on tiny test graphs).
    Thresholds that keep no page are never chosen. Returns (chosen threshold, reason).
    """
    by = {t.spec: t for t in ths}
    cands = [by[s] for s in grid if s in by and by[s].top]
    if not cands:
        raise ValueError("no threshold on the grid keeps any page")
    for cur, nxt in zip(cands, cands[1:]):
        need = math.ceil(stable * len(cur.top) / TOP_K)
        ov = overlap(cur.top, nxt.top)
        if ov >= need:
            return cur, (f"smallest tau on the grid {', '.join(grid)} whose ratio top-{len(cur.top)} "
                         f"shares {ov}/{len(cur.top)} pages with the top-{len(nxt.top)} at "
                         f"tau = {nxt.spec} (stability threshold {need})")
    chosen = by[fallback] if fallback in by and by[fallback].top else cands[-1]
    return chosen, (f"no tau on the grid reached {stable}/{TOP_K} overlap with the next one; "
                    f"fallback tau = {chosen.spec}")


# -------------------------------------------------------------------------- titles
def fetch_titles(titles: Optional[DataFrame], ids) -> dict[int, str]:
    """{id: title} for the given ids, with ONE filtered scan of the titles table."""
    ids = sorted({int(i) for i in ids})
    if titles is None or not ids:
        return {}
    rows = (titles.where(F.col("id").isin(ids))
            .groupBy("id").agg(F.min("title").alias("title"))   # a few ids have several titles
            .collect())
    return {int(r["id"]): r["title"] for r in rows}


# -------------------------------------------------------------------------- output
def _fmt(x, kind: str) -> str:
    if x is None:
        return ""
    if kind == "e":
        return f"{x:.6e}"
    if kind == "f1":
        return f"{x:,.1f}"
    if kind == "f2":
        return f"{x:,.2f}"
    return str(x)


def write_table(path_base: str, title: str, columns: list[tuple[str, str, str]], rows: list[dict],
                note: str = "") -> None:
    """Write ``path_base``.csv (full precision) and ``path_base``.md (formatted).

    columns: (key, header, md format) with format one of '', 'e', 'f1', 'f2'.
    """
    os.makedirs(os.path.dirname(path_base) or ".", exist_ok=True)
    with open(path_base + ".csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow([c[0] for c in columns])
        for r in rows:
            w.writerow([("" if r.get(c[0]) is None else repr(r[c[0]]) if isinstance(r.get(c[0]), float)
                         else r[c[0]]) for c in columns])
    lines = [f"### {title}", ""]
    if note:
        lines += [note, ""]
    lines.append("| " + " | ".join(c[1] for c in columns) + " |")
    lines.append("|" + "|".join("---:" if c[2] else "---" for c in columns) + "|")
    for r in rows:
        lines.append("| " + " | ".join(_md_cell(_fmt(r.get(c[0]), c[2])) for c in columns) + " |")
    with open(path_base + ".md", "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")


def _md_cell(s: str) -> str:
    return s.replace("|", "\\|")


def _decorate(rows: list[dict], titles: dict, num_pages: int, keys=("r", "pr", "ppr")) -> list[dict]:
    out = []
    for rank, r in enumerate(rows, 1):
        d = {"rank": rank, "id": int(r["id"]), "title": titles.get(int(r["id"]))}
        for k in keys:
            if k in r:
                d[k] = float(r[k])
                d[f"{k}_x_N"] = float(r[k]) * num_pages
        if "ratio" in r:
            d["ratio"] = float(r["ratio"])
        out.append(d)
    return out


PR_COLS = [("rank", "#", ""), ("id", "id", ""), ("title", "title", ""),
           ("r", "PR", "e"), ("r_x_N", "PR x N", "f1")]
PPR_COLS = [("rank", "#", ""), ("id", "id", ""), ("title", "title", ""),
            ("r", "PPR", "e"), ("r_x_N", "PPR x N", "f1")]
RATIO_COLS = [("rank", "#", ""), ("id", "id", ""), ("title", "title", ""),
              ("ratio", "PPR/PR", "f1"), ("ppr", "PPR", "e"), ("ppr_x_N", "PPR x N", "f1"),
              ("pr", "PR", "e"), ("pr_x_N", "PR x N", "f2")]


@dataclass
class AnalysisResult:
    top_pr: list = field(default_factory=list)
    top_ppr: list = field(default_factory=list)
    top_ratio: list = field(default_factory=list)
    thresholds: list = field(default_factory=list)
    chosen: Optional[Threshold] = None
    reason: str = ""
    num_reach: int = 0
    files: list = field(default_factory=list)


def analyse(pr: Optional[DataFrame], ppr: Optional[DataFrame], titles: Optional[DataFrame],
            num_pages: int, out_dir: str, k: int = TOP_K, tau_spec: Optional[str] = None,
            specs=SENSITIVITY_SPECS, source_id: Optional[int] = None) -> AnalysisResult:
    """Compute every ranking, fetch titles once and write the CSV/Markdown tables to ``out_dir``.

    pr / ppr: (id, r) rank tables (either may be None). tau_spec: force the threshold
    (otherwise :func:`choose_tau`). The forced spec is added to the sensitivity table.
    """
    res = AnalysisResult()
    raw_pr = top_k(pr, k) if pr is not None else []
    raw_ppr = top_k(ppr, k) if ppr is not None else []
    if pr is not None and ppr is not None:
        joined = join_ranks(pr, ppr)
        all_specs = list(dict.fromkeys(list(specs) + ([tau_spec] if tau_spec else [])))
        res.thresholds, res.num_reach = evaluate_thresholds(joined, all_specs, num_pages, k)
        if tau_spec:
            res.chosen = next(t for t in res.thresholds if t.spec == tau_spec)
            res.reason = f"tau forced on the command line ({tau_spec})"
        else:
            res.chosen, res.reason = choose_tau(res.thresholds)
    ids = [r["id"] for r in raw_pr + raw_ppr] + [r["id"] for t in res.thresholds for r in t.top]
    names = fetch_titles(titles, ids)

    res.top_pr = _decorate(raw_pr, names, num_pages)
    res.top_ppr = _decorate(raw_ppr, names, num_pages)
    if pr is not None:
        write_table(os.path.join(out_dir, "top20_pr"), f"Top {k} PageRank (N = {num_pages:,})",
                    PR_COLS, res.top_pr, "PR x N: rank relative to the average page (1/N).")
        res.files += ["top20_pr.csv", "top20_pr.md"]
    if ppr is not None:
        src = f" from {names.get(source_id, source_id)} ({source_id})" if source_id else ""
        write_table(os.path.join(out_dir, "top20_ppr"), f"Top {k} Personalized PageRank{src}",
                    PPR_COLS, res.top_ppr, "PPR x N: rank relative to the average page (1/N).")
        res.files += ["top20_ppr.csv", "top20_ppr.md"]
    if res.chosen is not None:
        res.top_ratio = _decorate(res.chosen.top, names, num_pages)
        write_table(os.path.join(out_dir, "top20_ratio"),
                    f"Top {k} PPR/PR with PPR > tau = {res.chosen.spec} = {res.chosen.tau:.3e}",
                    RATIO_COLS, res.top_ratio,
                    f"{res.chosen.kept:,} of {res.num_reach:,} pages with PPR > 0 pass the threshold "
                    f"(tau chosen as the {res.reason}).")
        res.files += ["top20_ratio.csv", "top20_ratio.md"]
        path = os.path.join(out_dir, "ratio_sensitivity.md")
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(sensitivity_markdown(res, names, num_pages, k))
        res.files.append("ratio_sensitivity.md")
    return res


def sensitivity_markdown(res: AnalysisResult, names: dict, num_pages: int, k: int = TOP_K) -> str:
    """Sensitivity of the ratio top-k to tau, and the justification of the chosen tau."""
    ths, chosen = res.thresholds, res.chosen
    low = LOW_PPR_FACTOR / num_pages
    lines = [
        "### PPR/PR ratio: sensitivity to the PPR threshold tau", "",
        f"N = {num_pages:,} pages (1/N = {1 / num_pages:.3e}); N_reach = {res.num_reach:,} pages "
        f"have PPR > 0. Thresholds are multiples of this run's own 1/N. "
        f"'low PPR' = PPR < {LOW_PPR_FACTOR}/N.", "",
        f"| tau | value | pages kept | PPR mass kept | overlap with chosen top-{k} "
        f"| overlap with next tau | min PPR x N in top-{k} | low-PPR pages in top-{k} "
        f"| median PR x N in top-{k} |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for i, t in enumerate(ths):
        nxt = ths[i + 1] if i + 1 < len(ths) else None
        pprs = [r["ppr"] for r in t.top]
        prs = sorted(r["pr"] * num_pages for r in t.top)
        med = prs[len(prs) // 2] if prs else None
        mark = " **(chosen)**" if t is chosen else ""
        lines.append(
            f"| {t.spec}{mark} | {t.tau:.3e} | {t.kept:,} | {t.kept_mass:.4f} "
            f"| {overlap(t.top, chosen.top)}/{len(t.top)} "
            f"| {overlap(t.top, nxt.top) if nxt else '-'} "
            f"| {min(pprs) * num_pages:,.1f} | {sum(p < low for p in pprs)} "
            f"| {med:,.2f} |" if pprs else
            f"| {t.spec}{mark} | {t.tau:.3e} | {t.kept:,} | {t.kept_mass:.4f} | - | - | - | - | - |")
    lines += ["", f"#### Ratio top-{k} titles for each tau", "",
              "| # | " + " | ".join(t.spec for t in ths) + " |",
              "|---:|" + "---|" * len(ths)]
    for i in range(k):
        cells = []
        for t in ths:
            if i < len(t.top):
                r = t.top[i]
                name = names.get(int(r["id"]), str(r["id"]))
                cells.append(_md_cell(f"{name} ({r['ratio']:,.0f})"))
            else:
                cells.append("")
        lines.append(f"| {i + 1} | " + " | ".join(cells) + " |")
    lines += ["", "#### Choice of tau", "", justification(res, num_pages, k), ""]
    return "\n".join(lines)


def justification(res: AnalysisResult, num_pages: int, k: int = TOP_K) -> str:
    """One paragraph explaining the chosen tau with the numbers of this run."""
    c = res.chosen
    by = {t.spec: t for t in res.thresholds}
    lowest = by.get(TAU_GRID[0])
    low = LOW_PPR_FACTOR / num_pages
    txt = (f"The ratio PPR/PR rewards pages that are much more visited from Nantes than in general, "
           f"but a page with a tiny PPR can still get a large ratio when its PR is tiny too "
           f"(few, obscure in-links); such pages are noise, not 'pages about Nantes'. "
           f"We therefore keep only pages with PPR > tau, tau = k/N meaning 'at least k times the "
           f"share of an average page'. The rule was fixed before looking at the results: take the "
           f"smallest tau on the grid {', '.join(TAU_GRID)} whose top-{k} is stable, i.e. shares at "
           f"least {STABLE_OVERLAP}/{k} pages with the top-{k} of the next, 10x larger, tau. "
           f"Here this gives tau = {c.spec} = {c.tau:.3e} ({res.reason}). "
           f"It keeps {c.kept:,} of the {res.num_reach:,} pages reachable from Nantes, "
           f"which hold {c.kept_mass:.1%} of the PPR mass")
    if lowest is not None and lowest is not c:
        n_low = sum(r["ppr"] < low for r in lowest.top)
        txt += (f"; with tau = {lowest.spec}, {n_low} of the top-{k} pages have PPR < "
                f"{LOW_PPR_FACTOR}/N and the list shares only {overlap(lowest.top, c.top)}/{k} "
                f"pages with the chosen one")
    txt += "."
    if c.top:
        # PR(p) >= (1-d)/N (teleport term), so ratio(p) <= PPR(p) * N / (1-d): a page can only
        # beat the k-th ratio if its PPR exceeds ratio_k * (1-d) / N.
        r_k = c.top[-1]["ratio"]
        bound = r_k * (1 - DAMPING)
        txt += (f" Why the list hardly depends on tau: the teleport term gives every page "
                f"PR >= (1-d)/N, hence PPR/PR <= PPR x N/(1-d). The {len(c.top)}th ratio is "
                f"{r_k:,.0f}, so only pages with PPR > {bound:,.0f}/N could enter the top-{len(c.top)}; "
                f"every tau below that gives the same top-{len(c.top)} (see the table for the first tau "
                f"that changes it). The threshold is kept because rule 6 requires an explicit one, "
                f"and its value comes from the rule above, fixed in advance.")
        nobody = by.get("0")
        if nobody is not None:
            txt += (f" Without any threshold (PPR > 0) the top-{len(c.top)} shares "
                    f"{overlap(nobody.top, c.top)}/{len(c.top)} pages with the chosen one.")
    return txt


# ----------------------------------------------------------------------- CLI (saved ranks)
def main(argv=None) -> int:
    """Re-run the analysis from ranks saved by ``src/main.py --save-ranks`` (no PageRank rerun)."""
    from src.config import get_spark
    from src.remote_io import exists, is_remote, join, remove_staging, staging_dir, upload_tree

    ap = argparse.ArgumentParser(description="PR/PPR rankings from saved rank tables")
    ap.add_argument("--ranks", required=True, help="dir with pr/ and ppr/ Parquet (id, r)")
    ap.add_argument("--titles", default=None)
    ap.add_argument("--num-pages", type=int, default=None, help="N (default: count of pr)")
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--tau", default=None, help="force tau (k/N, k/Nreach, topK or a number)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--source", type=int, default=67453, help="PPR source id (table title only)")
    ap.add_argument("--master", default=None)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    n = args.partitions
    spark = get_spark("pagerank-analysis", n, master=args.master)

    def load(name):
        path = join(args.ranks, name)
        if not exists(spark, path):
            return None
        df = spark.read.parquet(path).select("id", "r")
        # Re-read ranks lost their partitioning: one repartition per table (offline analysis).
        return df.repartition(n, "id").sortWithinPartitions("id").localCheckpoint(eager=True)

    pr, ppr = load("pr"), load("ppr")
    num_pages = args.num_pages or (pr or ppr).count()
    titles = spark.read.parquet(args.titles) if args.titles else None
    # A URI --out (gs://... on Dataproc): write on the driver, then upload (see src/remote_io.py).
    stage = staging_dir("pagerank-analysis-") if is_remote(args.out) else None
    try:
        res = analyse(pr, ppr, titles, num_pages, stage or args.out, tau_spec=args.tau,
                      source_id=args.source if ppr is not None else None)
        if stage:
            upload_tree(spark, stage, args.out)
    finally:
        if stage:
            remove_staging(stage)
    print("wrote", ", ".join(res.files), "to", args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
