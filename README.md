# PageRank and Personalized PageRank from Nantes on Wikipedia (PySpark DataFrames)

- **Group:** Ahmad Fatayerji, Ziad Ijja, Mohammad Nour Ali
- **Source code:** https://github.com/ahmad-fatayerji/PageRank_2026-2027
- **Course:** Large Scale Data Management 2026-2027 (P. Molli)

We compute PageRank (PR) and Personalized PageRank (PPR) from **Nantes** (page id 67453) on the English Wikipedia link graph of 2018-03-01 (WikiLinkGraphs). The code uses the **PySpark DataFrame API only**: no RDDs and no GraphFrames. It runs exactly 20 iterations from r = v. The links ⋈ ranks join is co-partitioned, so each iteration has **one Exchange**, the `groupBy(dst)`. The lineage is cut at every iteration with `localCheckpoint(eager=True)`.

## Contents

| # | Section | Assignment item |
|---|---|---|
| 1 | [Method](#1-method) | formula, teleport vectors, N, Σr = 1 check |
| 2 | [Data preparation](#2-data-preparation) | why the `.gz` is a problem and what we do about it; graph statistics |
| 3 | [Top 20 PageRank](#3-top-20-pagerank) | which entity is at the center of Wikipedia? |
| 4 | [Personalized PageRank from Nantes](#4-personalized-pagerank-from-nantes) | top 20 PPR, top 20 PPR/PR, the threshold τ, commentary |
| 5 | [Execution times](#5-execution-times) | 2 / 4 / 6 nodes, PR and PPR, preparation vs per-iteration |
| 6 | [Execution plan and lineage](#6-execution-plan-and-lineage) | one iteration's plan with no shuffle on the join; how the lineage is cut |
| 7 | [Correctness](#7-correctness) | tests against numpy and networkx, Σr = 1 in the real runs |
| 8 | [Bonus: 2008 vs 2018](#8-bonus-2008-vs-2018) | the 2008 snapshot |
| 9 | [How to run](#9-how-to-run) | Docker locally, Dataproc |
| 10 | [Repository layout](#10-repository-layout) | |
| 11 | [References](#11-references) | |

**Status.** The 2/4/6-node timings come from GCP Dataproc runs on identical Ice Lake VMs ([section 5.1](#51-the-2--4--6-node-comparison-gcp-dataproc)). The same runs reproduced every top 20 below exactly. The top 20 tables, the plan and the bonus were first produced on a local Docker Spark cluster.

---

## 1. Method

For every page p, at every iteration, with **d = 0.85**:

```
r(p) ← (1 − d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```

- `deg(u)` is the out-degree of u.
- `D` is the total rank held by pages with **no outgoing link** (dangling pages). That mass is redistributed according to v, so it is never lost.
- **N** is the number of distinct pages that are the source or the target of a link: N = |distinct(src ∪ dst)|. Pages with no in-link are kept.
- **PR:** v(p) = 1/N. **PPR:** v(67453) = 1 (Nantes), and v(p) = 0 for every other page.
- Both start from **r = v** and run **exactly 20 iterations**.
- After every iteration the job computes Σr, **asserts |1 − Σr| < 1e-9**, and logs it to `iterations_<mode>.csv`. The worst errors in the real runs are listed in [section 7](#7-correctness).

PR and PPR share one code path, [`src/pagerank.py`](src/pagerank.py). They differ only in the `v` column. One iteration, `pagerank_step`, does the following:

1. `contribs = links ⋈ nodes[deg > 0]` on `links.src = nodes.id`, giving `(dst, r/deg)`. This join is co-partitioned and does not shuffle.
2. `sums = contribs.groupBy(dst).sum()`. This is the **only Exchange** of the iteration.
3. `nodes ⟕ sums` on `nodes.id = sums.dst`, then `r' = (1−d)·v + d·(coalesce(s, 0) + v·D)`. This join is co-partitioned too.
4. `localCheckpoint(eager=True)` materialises the new ranks and cuts the lineage.
5. One small aggregation job computes Σr and the next D. D enters the next iteration as a **scalar literal**, not as a join.

---

## 2. Data preparation

Details: [`docs/data.md`](docs/data.md). Code: [`src/prepare_data.py`](src/prepare_data.py).

**The `.gz` cannot be split. What do we do?** A gzip stream has no sync points, so Spark reads the whole 2.4 GB file in **one task on one core**, whatever the cluster size. We pay that cost **once**. `prepare_data.py convert` reads the `.gz` with an explicit schema, immediately repartitions it by `src`, and writes **Parquet**, which is columnar, compressed and splittable. **No other job reads the `.gz`.** On the 2018 file, the single-task read took 444.2 s of the 611.7 s conversion. Every later job, local or on Dataproc, reads `links/` in parallel.

**Parsing and cleaning choices:**
- The file is tab-separated. It is read with `quote=""`, because about 16,000 titles contain `"`; the titles are unquoted afterwards.
- A trailing CRLF `\r` is stripped from the last column.
- Ids are **`int` everywhere**. Int and long keys hash differently, which would silently break co-partitioning.
- Malformed ids are dropped and counted. There were none.
- `(src, dst)` duplicates are removed (none in 2018). Self-loops are kept, as in the networkx/numpy references.
- `titles/` keeps one title per id.
- The **10 % sample** is a seeded hash edge sample (`xxhash64(src, dst, seed)`, seed 42). The job asserts that it contains **Nantes with out-degree > 0**.

| | 2018 full graph | 2018 10 % sample | 2008 full graph (bonus) |
|---|---:|---:|---:|
| Rows read from the .gz | 163,380,007 | – (sampled from Parquet) | 50,270,571 |
| Malformed rows dropped / duplicates removed | 0 / 0 | – | 0 / 0 |
| Edges (links) | 163,380,007 | 16,338,379 | 50,270,571 |
| N (distinct src ∪ dst) | 13,685,337 | 6,172,735 | 3,676,126 |
| Self-loops (kept) | 17,366 | 1,737 | 40,876 |
| Pages with out-links | 13,668,917 | 4,886,213 | 3,471,718 |
| Dangling pages (out-degree 0) | 16,420 | 1,286,522 | 204,408 |
| Pages without in-links | 5,380,306 | 2,553,208 | 1,225,551 |
| Nantes (67453) out / in degree | 585 / 2,769 | 53 / 293 | 162 / 705 |
| Parquet size of `links/` | 1.21 GB | 136 MB | 0.41 GB |
| Conversion time (of which single-task .gz read) | 611.7 s (444.2 s) | 34.8 s (no .gz) | 167.9 s (119.2 s) |

Source: `stats.json` / `stats_links_10pct.json`, written by `prepare_data.py` next to the Parquet output. The data itself is not committed.

**Redirect-like pages.** About 5.14 M of the 2018 pages that have no in-link have exactly one out-link, and their titles look like redirects (for example `BaltimoreRavens`). That is about **38 % of N**. The assignment defines N as every source or target, so they stay in N. Their effect on the results is discussed in [section 4](#4-personalized-pagerank-from-nantes).

---

## 3. Top 20 PageRank

Full 2018 graph, N = 13,685,337, 20 iterations. Source: [`results/local_full/top20_pr.md`](results/local_full/top20_pr.md). *PR × N* is the rank relative to the average page.

| # | title | PR | PR x N |
|---:|---|---:|---:|
| 1 | United States | 1.414883e-03 | 19,363.2 |
| 2 | World War II | 6.551009e-04 | 8,965.3 |
| 3 | United Kingdom | 6.187817e-04 | 8,468.2 |
| 4 | Germany | 5.575217e-04 | 7,629.9 |
| 5 | The New York Times | 5.273064e-04 | 7,216.4 |
| 6 | Association football | 5.261078e-04 | 7,200.0 |
| 7 | List of sovereign states | 5.238665e-04 | 7,169.3 |
| 8 | Race and ethnicity in the United States Census | 5.001767e-04 | 6,845.1 |
| 9 | India | 4.917293e-04 | 6,729.5 |
| 10 | Canada | 4.686603e-04 | 6,413.8 |
| 11 | New York City | 4.433851e-04 | 6,067.9 |
| 12 | Animal | 4.122546e-04 | 5,641.8 |
| 13 | Catholic Church | 4.094745e-04 | 5,603.8 |
| 14 | China | 4.064273e-04 | 5,562.1 |
| 15 | Australia | 3.970956e-04 | 5,434.4 |
| 16 | Italy | 3.875544e-04 | 5,303.8 |
| 17 | London | 3.850095e-04 | 5,269.0 |
| 18 | Japan | 3.826858e-04 | 5,237.2 |
| 19 | Russia | 3.798282e-04 | 5,198.1 |
| 20 | England | 3.797292e-04 | 5,196.7 |

**The center of Wikipedia is United States.** Its PR is 1.414883e-03, which is 19,363 times the average page and more than twice the rank of #2, World War II (8,965 × average). The rest of the top 20 is made of three kinds of pages:

- **Countries:** United Kingdom, Germany, India, Canada, China, Australia, Italy, Japan, Russia and England.
- **Large cities:** New York City and London.
- **"Infrastructure" pages** that very many articles link through citations, templates or infoboxes:
  - The New York Times (a citation source);
  - Association football;
  - List of sovereign states;
  - Race and ethnicity in the United States Census (from the infobox of every US place);
  - Animal (from taxoboxes);
  - Catholic Church.

So the random surfer gathers on pages that templates and citations link en masse. This reflects the link structure of geography, biography and taxonomy articles more than editorial "importance".

---

## 4. Personalized PageRank from Nantes

More commentary: [`docs/results_commentary.md`](docs/results_commentary.md).

### 4.1 Top 20 PPR

Source: [`results/local_full/top20_ppr.md`](results/local_full/top20_ppr.md).

| # | title | PPR | PPR x N |
|---:|---|---:|---:|
| 1 | Nantes | 1.521995e-01 | 2,082,901.0 |
| 2 | Departments of France | 1.909146e-03 | 26,127.3 |
| 3 | Communes of France | 1.690932e-03 | 23,141.0 |
| 4 | Paris | 1.221908e-03 | 16,722.2 |
| 5 | World War II | 1.060605e-03 | 14,514.7 |
| 6 | Loire-Atlantique | 1.046822e-03 | 14,326.1 |
| 7 | Loire | 1.039581e-03 | 14,227.0 |
| 8 | United States | 1.037705e-03 | 14,201.3 |
| 9 | Brittany | 8.417610e-04 | 11,519.8 |
| 10 | Pays de la Loire | 8.362211e-04 | 11,444.0 |
| 11 | Germany | 8.250646e-04 | 11,291.3 |
| 12 | United Kingdom | 8.072891e-04 | 11,048.0 |
| 13 | Communes of the Loire-Atlantique department | 7.648157e-04 | 10,466.8 |
| 14 | Prefectures in France | 7.194758e-04 | 9,846.3 |
| 15 | Italy | 6.886994e-04 | 9,425.1 |
| 16 | Marseille | 6.807945e-04 | 9,316.9 |
| 17 | Latin | 6.647692e-04 | 9,097.6 |
| 18 | Nantes Metropolis | 6.443723e-04 | 8,818.5 |
| 19 | French Revolution | 6.377831e-04 | 8,728.3 |
| 20 | Spain | 5.994161e-04 | 8,203.2 |

- **Nantes itself holds 15.2 % of the PPR mass.** It receives the whole restart mass, 1 − d = 0.15, at every step, plus the walks that come back to it.
- **French administrative hubs come next.** Nantes links to them and they are heavily linked themselves: Departments of France, Communes of France, Paris, Loire-Atlantique, Loire, Brittany, Pays de la Loire, Communes of the Loire-Atlantique department, Prefectures in France, Nantes Metropolis and Marseille.
- **The global hubs from the PR top 20 are mixed in:** World War II, United States, Germany, United Kingdom and Italy, plus Latin, French Revolution and Spain. Two to five hops from Nantes, the walk has spread enough to reach them, and they collect PPR mass for the same structural reasons as in PR.

So the plain PPR top 20 mixes **local relevance** with **general popularity**.

### 4.2 Top 20 PPR/PR, with PPR > τ = 1/N

Source: [`results/local_full/top20_ratio.md`](results/local_full/top20_ratio.md). τ = 1/N = 7.307e-08.

| # | title | PPR/PR | PPR | PPR x N | PR | PR x N |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Nantes | 14,066.5 | 1.521995e-01 | 2,082,901.0 | 1.082001e-05 | 148.08 |
| 2 | Brittany (region) | 8,275.6 | 2.211445e-04 | 3,026.4 | 2.672246e-08 | 0.37 |
| 3 | Château des Ducs de Bretagne | 8,275.6 | 2.211445e-04 | 3,026.4 | 2.672246e-08 | 0.37 |
| 4 | Ile de Nantes | 8,275.6 | 2.211445e-04 | 3,026.4 | 2.672246e-08 | 0.37 |
| 5 | West France | 7,851.3 | 2.211520e-04 | 3,026.5 | 2.816759e-08 | 0.39 |
| 6 | Passage Pommeraye | 7,820.7 | 2.234697e-04 | 3,058.3 | 2.857422e-08 | 0.39 |
| 7 | Coupes de France | 7,751.2 | 2.211512e-04 | 3,026.5 | 2.853127e-08 | 0.39 |
| 8 | Palais de la Bourse (Nantes) | 7,512.8 | 2.357939e-04 | 3,226.9 | 3.138544e-08 | 0.43 |
| 9 | Cantons of Nantes | 7,497.7 | 2.216559e-04 | 3,033.4 | 2.956305e-08 | 0.40 |
| 10 | Paul-Louis Rossi | 7,317.5 | 2.213427e-04 | 3,029.1 | 3.024829e-08 | 0.41 |
| 11 | Fouace | 7,118.4 | 2.212099e-04 | 3,027.3 | 3.107592e-08 | 0.43 |
| 12 | Île de Nantes | 6,710.9 | 4.109011e-04 | 5,623.3 | 6.122853e-08 | 0.84 |
| 13 | Tour Bretagne | 6,384.7 | 2.278653e-04 | 3,118.4 | 3.568908e-08 | 0.49 |
| 14 | Johanna Rolland | 6,230.2 | 2.402290e-04 | 3,287.6 | 3.855850e-08 | 0.53 |
| 15 | Order of the Ladies of the Cord | 6,075.5 | 2.225339e-04 | 3,045.5 | 3.662812e-08 | 0.50 |
| 16 | Estuaire (biennale) | 6,070.4 | 2.234764e-04 | 3,058.4 | 3.681389e-08 | 0.50 |
| 17 | A Little Tour in France | 5,985.8 | 2.212986e-04 | 3,028.5 | 3.697084e-08 | 0.51 |
| 18 | Timeline of Nantes | 5,738.1 | 2.214283e-04 | 3,030.3 | 3.858930e-08 | 0.53 |
| 19 | École de design Nantes Atlantique | 5,251.0 | 2.319490e-04 | 3,174.3 | 4.417277e-08 | 0.60 |
| 20 | Piriac-sur-Mer | 5,241.9 | 2.265320e-04 | 3,100.2 | 4.321554e-08 | 0.59 |

**Commentary: what the ratio changes.** Dividing by PR removes general popularity, and the list changes completely. Only Nantes is in both the PPR and the ratio top 20. After Nantes, every page is specific to Nantes:

- **Monuments and places:** Château des Ducs de Bretagne, Île de Nantes, Passage Pommeraye, Palais de la Bourse, Tour Bretagne.
- **Institutions:** Cantons of Nantes, Johanna Rolland (the mayor), École de design Nantes Atlantique, the Estuaire biennale.
- **Food and history:** fouace, the Order of the Ladies of the Cord (founded by Anne of Brittany), Timeline of Nantes.
- **Nearby places and culture:** Piriac-sur-Mer, the writer Paul-Louis Rossi, Henry James's *A Little Tour in France*.

These are **pages reached almost only through the Nantes article**. Their PR is barely above the teleport floor (PR × N between 0.37 and 0.84), while their PPR is at least 3,000 times the average. Ranks 2–4 even share exactly the same values, PPR = 2.211445e-04 and PR = 2.672246e-08. These are the values of a page whose **only in-link is Nantes**:

- PPR = d · PPR(Nantes) / deg(Nantes) = 0.85 × 0.15220 / 585.
- PR = (1 − d)/N + d·D/N + d · PR(Nantes)/585.

Several of these titles look like redirects: Brittany (region), Ile de Nantes (next to Île de Nantes at #12), West France and Coupes de France. That is a reading of the titles; we did not check them against a redirect list.

### 4.3 The threshold τ and its justification

A page with a tiny PPR can still get a large ratio if its PR is tiny too. Such a page is noise, not "a page about Nantes". The ratio ranking therefore keeps only the pages with **PPR > τ**, where τ = k/N means "at least k times the share of an average page".

**The rule was fixed before looking at results:** take the smallest τ on the grid {1, 10, 100, 1000}/N whose top 20 shares at least 15 of its 20 pages with the top 20 of the next, 10× larger τ. On the full graph, it picks **τ = 1/N**.

Sensitivity table (excerpt of [`results/local_full/ratio_sensitivity.md`](results/local_full/ratio_sensitivity.md)). N_reach = 7,805,674 pages have PPR > 0. "Overlap with next tau" is the stability criterion of the rule; "low-PPR pages" have PPR < 10/N.

| tau | value | pages kept | PPR mass kept | overlap with chosen top-20 | overlap with next tau | min PPR x N in top-20 | low-PPR pages in top-20 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0.000e+00 | 7,805,674 | 1.0000 | 20/20 | 20 | 3,026.4 | 0 |
| 1/N **(chosen)** | 7.307e-08 | 876,341 | 0.9371 | 20/20 | 20 | 3,026.4 | 0 |
| 10/N | 7.307e-07 | 137,653 | 0.7819 | 20/20 | 20 | 3,026.4 | 0 |
| 100/N | 7.307e-06 | 12,501 | 0.5394 | 20/20 | 20 | 3,026.4 | 0 |
| 1000/N | 7.307e-05 | 846 | 0.3516 | 20/20 | 1 | 3,026.4 | 0 |
| 10000/N | 7.307e-04 | 13 | 0.1653 | 1/13 | 1 | 10,466.8 | 0 |
| 10/Nreach | 1.281e-06 | 81,422 | 0.7280 | 20/20 | 20 | 3,026.4 | 0 |
| top1000 | 5.900e-05 | 1,000 | 0.3616 | 20/20 | - | 3,026.4 | 0 |

- **Why τ hardly matters here.** Every page has PR ≥ (1 − d)/N, so PPR/PR ≤ PPR·N/(1 − d). The 20th ratio is 5,241.9, so a page needs PPR > 786/N to enter the top 20. Every τ below that bound gives the same list, as the table confirms from τ = 0 up to 1000/N.
- **When it matters.** At τ = 10000/N, only 13 pages pass. The "ratio" list then degenerates into the PPR hubs (Communes of the Loire-Atlantique department, Loire-Atlantique, Loire …), down to United States with a ratio of about 1.
- **Why we keep it.** τ = 1/N is explicit, as the assignment asks. It removes the 6.9 M reachable pages with less than the average share, which hold 6.3 % of the PPR mass, and it costs nothing in the top 20. On the 10 % sample and on 2008, the same rule also picks 1/N.

### 4.4 Effect of the redirect-like pages

- **PR mass.** A page with no in-link has PR = (1 − d)/N + d·D/N at every iteration. The 5,380,306 pages without an in-link hold **5.92 % of the PR mass** (measured on the saved ranks; [`docs/results_commentary.md`](docs/results_commentary.md)). Most of them pass it on to a single target. This acts like a small extra teleport toward redirect targets.
- **Scale.** They make N about 1.6× larger, so 1/N, the floor (1 − d)/N and every "× N" figure are smaller than they would be without them. The order of the top pages does not depend on this scale.
- **PPR.** These pages can only be reached by teleporting, and the PPR teleport goes only to Nantes, so their PPR is 0. They never enter the ratio ranking. This is one reason why only 7.8 M of the 13.7 M pages are reachable from Nantes.

**10 % sample vs full graph.** The 10 % sample gives different ratio pages (results in [`results/local_10pct/`](results/local_10pct/)). One measured reason: Nantes has out-degree 53 in the sample and 585 in the full graph. Each page Nantes links to therefore gets an 11× smaller direct share of Nantes' PPR on the full graph, which reshuffles the pages fed mainly by Nantes. The README results are the full-graph ones.

---

## 5. Execution times

The assignment asks for **data preparation** (read Parquet, split, partition and materialise links and nodes) separately from the **per-iteration** time, for PR and for PPR. `src/timing.py` writes these to `timings.csv`, one row per (run, mode):

- `prep_s` is the preparation.
- `init_s` is v, r = v and the first Σr check.
- `iter_1 … iter_20` are the wall times of the iterations. Each one includes the step, its eager checkpoint, and the Σr/D job.

### 5.1 The 2 / 4 / 6-node comparison (GCP Dataproc)

Run on 2026-12-06 on GCP Dataproc (image `2.2.90-debian12`, Spark 3.5.3, `europe-west1-b`), all from commit `c8a7a82`. Scripts: `scripts/dataproc_*.sh`. Runbook: [`docs/cloud.md`](docs/cloud.md). Run log, with the hardware of every VM: [`docs/cloud_runs.md`](docs/cloud_runs.md). To rerun it on another project, see [`docs/reproduce_gcp.md`](docs/reproduce_gcp.md).

- **Identical hardware on every node of every config:** `n2-standard-4` (4 vCPU, 16 GB), 64 GB pd-balanced disk, CPU platform pinned to **Intel Ice Lake** (`--master/worker-min-cpu-platform`). After creating each cluster, the script recorded every VM and would have aborted before any job if two VMs differed. All 15 VMs of the three timed clusters are identical: `results/cloud/<N>w/specs_*.md`. The largest cluster uses 28 vCPU, master included, within the 32-vCPU cap.
- **Executors are pinned:** 1 executor per worker with 4 cores, 8g heap and 2g overhead; dynamic allocation is off. Every job's `run_info.json` confirms `master = yarn`, `executors = N` and `cores_total = 4N`.
- **n = 3 × executor cores** (24 / 48 / 72), with `spark.sql.shuffle.partitions = n`. AQE and auto-broadcast are off. Every job's plan check found exactly **one Exchange** per iteration, and the largest per-iteration |1 − Σr| was 1.1e-11.
- **Preparation is timed per mode.** PR and PPR run as **separate jobs** on the full 2018 graph (`prep_shared=False`). Preparation = read the Parquet, split, `repartition(n, key)`, and materialize links and pages. It is reported apart from the 20 iterations.
- Before the timed jobs, each cluster ran a 10 % `--explain` job. The top 20s of every cloud run (PR, PPR, ratio, 2008, 10 %) are **identical, in the same order,** to the local ones.

| Workers | vCPU (incl. master) | Executor cores | n | Mode | Preparation (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) | Job total (s) |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 2 | 12 | 8 | 24 | PR | 184.5 | 57.5 | 50.4 / 63.0 | 1150.1 | 1342.4 |
| 2 | 12 | 8 | 24 | PPR | 174.3 | 55.6 | 48.8 / 64.1 | 1112.3 | 1297.3 |
| 4 | 20 | 16 | 48 | PR | 62.5 | 18.8 | 17.4 / 21.6 | 376.5 | 440.6 |
| 4 | 20 | 16 | 48 | PPR | 66.1 | 19.8 | 17.8 / 23.3 | 396.9 | 465.3 |
| 6 | 28 | 24 | 72 | PR | 66.7 | 16.8 | 15.5 / 22.4 | 336.0 | 404.0 |
| 6 | 28 | 24 | 72 | PPR | 75.2 | 18.1 | 15.5 / 23.0 | 361.6 | 438.7 |

Job total = preparation + init (v, r = v, first Σr check: 1–11 s) + 20 iterations. Source: [`results/cloud/timings.csv`](results/cloud/timings.csv), `_full_` rows only. The `_10pct` and `_2008` rows share one preparation between PR and PPR.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/cloud/timings_dark.svg">
  <img alt="Bar charts of the Dataproc timings for 2, 4 and 6 workers, PageRank and Personalized PageRank. Data preparation: 184.5 and 174.3 s on 2 workers, 62.5 and 66.1 s on 4, 66.7 and 75.2 s on 6. Mean iteration: 57.5 and 55.6 s, 18.8 and 19.8 s, 16.8 and 18.1 s. Job total: 1342 and 1297 s, 441 and 465 s, 404 and 439 s." src="results/cloud/timings_light.svg">
</picture>

*The table above as a chart. Each panel has its own scale. Generated by `python scripts/plot_cloud_timings.py` from `results/cloud/timings.csv`.*

**Speedup over 2 workers:**

| | 2 → 4 workers (2× cores) | 2 → 6 workers (3× cores) | 4 → 6 workers (1.5× cores) |
|---|---:|---:|---:|
| Mean iteration, PR | 3.05× | 3.42× | 1.12× |
| Mean iteration, PPR | 2.80× | 3.08× | 1.10× |
| Preparation, PR | 2.95× | 2.77× | 0.94× (slower) |
| Preparation, PPR | 2.64× | 2.32× | 0.88× (slower) |

**Commentary.**

- **2 → 4 workers is superlinear.** With twice the cores, iterations are about 3× faster. One measured cause is garbage collection. On 2 workers the executors spent **17–18 % of task time in JVM GC**, against **3.5–4 %** on 4 and 6 workers (Spark event logs, `JVM GC Time / Executor Run Time`). Each executor has about 5 GB of storage memory, so 2 executors hold the checkpointed graph and ranks (163 M links, 13.7 M pages) in about 10 GB in total, versus 20 GB with 4. GC alone accounts for only about 1.17× (0.96 / 0.82), so 2× cores × 1.17 ≈ 2.3×, short of the 3.05× observed. The rest is **not explained** by the metrics we have. Shuffle and sort spill were **0 bytes** on every config. That rules out spill, but not checkpoint blocks that fell back to disk, which Spark does not log by default.
- **4 → 6 workers adds little.** Iterations gain only 10–12 % for 50 % more cores, and preparation gets *slower* (+7 % PR, +14 % PPR). Two factors grow with the cluster:
  - n grows with the core count (48 → 72). Each iteration then has more, smaller tasks, and the fixed per-task and per-stage overheads weigh more.
  - Shuffle read grows for the same graph: **16.3 → 20.4 → 22.9 GB** per PR job on 2 → 4 → 6 workers. This is consistent with less map-side combining of the `groupBy(dst)` partial sums when the data is split into more partitions. That explanation is a hypothesis; we did not isolate it.

  Once the working set fits in memory (4 workers), the per-iteration cost is dominated by the shuffle, which more nodes do not shrink.
- **PR and PPR cost the same per iteration** (within 5–10 %). They run the same join and the same `groupBy`; only the teleport vector differs.
- **Limits of this comparison:**
  - Each figure comes from **a single run** (`REPEATS=1`). Iterations vary by ±15 % within a run (min/max column), so differences under about 10 % are not significant.
  - n changes with the cluster size, by design (3 tasks per core), so the 4 → 6 result mixes "more nodes" with "more partitions".
  - The 2-worker preparation (about 3 min) includes the same memory-pressure effect as its iterations.

The Spark event logs of every timed job are kept in `gs://BUCKET/spark-events` and can be opened in a local history server (`docs/cloud.md`, "Spark UI evidence"). The plan-level proof for each config is `results/cloud/<N>w/*/plan_iteration_<mode>.txt`.

### 5.2 Local development runs (NOT part of the comparison)

These runs used the local Docker standalone cluster: 2 workers in a single Docker VM on one machine. They are useful to size the cloud runs, but **they are not comparable with the 2/4/6-node runs**. Each was a `--mode both` run, so PR and PPR **share one preparation** (`prep_shared=True`). Count it once per run. Source: [`results/timings.csv`](results/timings.csv) and `results/<run>/iterations_<mode>.csv`.

| Run | Data | Cores | n | Mode | Preparation (s) | Init (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
|---|---|---:|---:|---|---:|---:|---:|---:|---:|
| local_10pct | 2018, 10 % | 4 | 16 | PR | 16.858 (shared) | 1.478 | 5.884 | 5.159 / 7.918 | 117.687 |
| local_10pct | 2018, 10 % | 4 | 16 | PPR | 16.858 (same prep) | 1.39 | 5.283 | 5.078 / 6.531 | 105.654 |
| local_full | 2018, full | 12 | 128 | PR | 76.568 (shared) | 2.346 | 28.168 | 25.134 / 38.57 | 563.352 |
| local_full | 2018, full | 12 | 128 | PPR | 76.568 (same prep) | 2.313 | 28.993 | 24.496 / 35.176 | 579.87 |
| bonus_2008 | 2008, full | 12 | 64 | PR | 17.4 (shared) | 0.587 | 3.541 | 3.016 / 5.9 | 70.821 |
| bonus_2008 | 2008, full | 12 | 64 | PPR | 17.4 (same prep) | 1.181 | 3.639 | 3.172 / 5.764 | 72.773 |

- **local_10pct** used 2 workers × 2 cores. **local_full** and **bonus_2008** used 2 workers × 6 cores / 6 GB, with 5 GB executors and a 3 GB driver.
- On the full graph, a first attempt with 2 GB executors and n = 32 ran out of memory during preparation.
- The 2018 graph has 3.3× more links than 2008 but takes about 8× longer per iteration on the same 12 cores. We did not profile this. Our hypothesis is that the 2018 working set spills to disk while the 2008 one fits in memory.

---

## 6. Execution plan and lineage

### 6.1 The plan of one iteration (full 2018 graph)

This is the physical plan of **PR iteration 2** in the full-graph run. It was saved by `src/main.py --explain` after the iteration had been checkpointed and timed. The excerpt is trimmed; the full file is [`results/local_full/plan_iteration_pr.txt`](results/local_full/plan_iteration_pr.txt), and the PPR plan, [`plan_iteration_ppr.txt`](results/local_full/plan_iteration_ppr.txt), has the same operator tree.

```
# Physical plan of PR iteration 2, run 'local_full', generated by src/main.py --explain
# input: /data/parquet/links   N=13685337 pages, 163380007 links, n = 128
# spark.sql.adaptive.enabled=false, spark.sql.autoBroadcastJoinThreshold=-1, spark.sql.shuffle.partitions=128, Spark 3.5.10
# Exchange operators in this iteration: 1 -> hashpartitioning(dst#1, 128), ENSURE_REQUIREMENTS, [plan_id=426]
# Lineage cut: localCheckpoint(eager=True) every iteration; partitioning of the inputs:
#   links: hashpartitioning(src#0, 128)
#   nodes (prepared): hashpartitioning(id#11, 128)
#   nodes after iteration 20: hashpartitioning(id#11, 128)

== Physical Plan ==
* Project (14)
+- * SortMergeJoin LeftOuter (13)
   :- * Project (2)
   :  +- * Scan ExistingRDD (1)
   +- * Sort (12)
      +- * HashAggregate (11)
         +- Exchange (10)
            +- * HashAggregate (9)
               +- * Project (8)
                  +- * SortMergeJoin Inner (7)
                     :- * Scan ExistingRDD (3)
                     +- * Project (6)
                        +- * Filter (5)
                           +- * Scan ExistingRDD (4)

(1) Scan ExistingRDD [codegen id : 1]
Output [4]: [id#11, deg#32, v#53, r#117]
Arguments: [id#11, deg#32, v#53, r#117], MapPartitionsRDD[50] at localCheckpoint at NativeMethodAccessorImpl.java:0, ExistingRDD, hashpartitioning(id#11, 128), [id#11 ASC NULLS FIRST]

(3) Scan ExistingRDD [codegen id : 2]
Output [2]: [src#0, dst#1]
Arguments: [src#0, dst#1], MapPartitionsRDD[8] at localCheckpoint at NativeMethodAccessorImpl.java:0, ExistingRDD, hashpartitioning(src#0, 128), [src#0 ASC NULLS FIRST]

(4) Scan ExistingRDD [codegen id : 3]
Output [4]: [id#164, deg#165, v#166, r#167]
Arguments: [id#164, deg#165, v#166, r#167], MapPartitionsRDD[50] at localCheckpoint at NativeMethodAccessorImpl.java:0, ExistingRDD, hashpartitioning(id#164, 128), [id#164 ASC NULLS FIRST]

(7) SortMergeJoin [codegen id : 4]
Left keys [1]: [src#0]
Right keys [1]: [id#164]
Join type: Inner
Join condition: None

(10) Exchange
Input [2]: [dst#1, sum#186]
Arguments: hashpartitioning(dst#1, 128), ENSURE_REQUIREMENTS, [plan_id=426]

(12) Sort [codegen id : 5]
Input [2]: [dst#1, s#161]
Arguments: [dst#1 ASC NULLS FIRST], false, 0

(13) SortMergeJoin [codegen id : 6]
Left keys [1]: [id#11]
Right keys [1]: [dst#1]
Join type: LeftOuter
Join condition: None

(14) Project [codegen id : 6]
Output [4]: [id#11, deg#32, v#53, ((0.15000000000000002 * v#53) + (0.85 * (coalesce(s#161, 0.0) + (v#53 * 5.625465300774829E-4)))) AS r#180]
Input [5]: [id#11, deg#32, v#53, dst#1, s#161]

(nodes 2, 5, 6, 8, 9 and 11 omitted: Project, Filter deg > 0, Project r/deg, Project, partial and final HashAggregate)
```

How to read it:

- **There is exactly one `Exchange`, (10), `hashpartitioning(dst#1, 128)`.** It is the `groupBy(dst)` that sums the contributions. `--explain` counts the Exchange operators and **fails the job** unless there is exactly one, on `dst` with n partitions.
- **The links side is not shuffled.** Scan (3) is the checkpointed `links` and reports `hashpartitioning(src#0, 128)`, sorted by `src`. The ranks side, scan (4), reports `hashpartitioning(id#164, 128)`, sorted by `id`. The join (7) `src = id` therefore needs no Exchange and no Sort on either side.
- **The join back is not shuffled either.** For (13) `id = dst`, the left side, scan (1), is the same checkpoint, `hashpartitioning(id, 128)`. The right side comes out of the Exchange already as `hashpartitioning(dst, 128)`, because `spark.sql.shuffle.partitions = 128 = n`. The only Sort, (12), sorts the **aggregated sums**, not the links or the ranks.
- **D is a scalar.** The literal `5.625465300774829E-4` in (14) is the D of this iteration, the same value as row 2 of [`results/local_full/iterations_pr.csv`](results/local_full/iterations_pr.csv). It is computed by a small separate job after each checkpoint, together with Σr. That job has its own tiny `Exchange SinglePartition`, a global aggregate of n partial sums. It is not part of this join plan.
- **No AQE and no broadcast.** The plan has no `AdaptiveSparkPlan` and no `BroadcastExchange`. Both joins are `SortMergeJoin`.

A smaller annotated version on a synthetic graph is in [`results/plan_iteration.txt`](results/plan_iteration.txt) (`python3 -m src.explain_iteration`).

### 6.2 How co-partitioning is achieved

DataFrames have no `partitionBy`. We use `repartition(n, key)` together with `spark.sql.shuffle.partitions = n`:

- `links(src int, dst int)`: `repartition(n, "src").sortWithinPartitions("src").localCheckpoint(eager=True)`, once, in the preparation.
- `nodes(id int, deg int, v double, r double)`: `repartition(n, "id").sortWithinPartitions("id")`, checkpointed.
- **The same n and the same key type, `int`, on both sides.** An int key and a long key hash differently, so a `long` side would be re-shuffled. A test checks this.
- **Explicit join conditions** (`links["src"] == pos["id"]`, `nodes["id"] == sums["dst"]`) with no renaming of `dst` to `id` and no cast, so the planner recognises the existing partitioning.
- **A pitfall we hit.** On an input that is already `int`, `cast("int").alias("src")` is a redundant alias, and the optimizer strips it. The checkpoint then reports `hashpartitioning` on the *pre-alias* attribute, which is not in its output, so the join silently re-shuffles the links. `partition_links` therefore casts only columns that are not already int.
- `src/config.get_spark` always sets `spark.sql.adaptive.enabled=false`, `spark.sql.autoBroadcastJoinThreshold=-1` and `spark.sql.shuffle.partitions=n`. `check_spark_conf` refuses to run otherwise. Every plan header records these settings.

### 6.3 Cutting the lineage

- **Method: `DataFrame.localCheckpoint(eager=True)` after every iteration.** The new ranks are materialised in the executors' block storage, and the next iteration's plan starts from a `Scan ExistingRDD` with no upstream lineage. The eager checkpoint also makes the per-iteration timing accurate. There is no RDD API call in our code; the `ExistingRDD`/`MapPartitionsRDD` names in the plan are Spark's internal representation of a checkpointed DataFrame.
- **It preserves partitioning (verified, Spark 3.5.10).** The checkpointed scans keep both `outputPartitioning` and `outputOrdering`, as seen in (1), (3) and (4) above: `hashpartitioning(id, 128), [id ASC NULLS FIRST]`. In addition, `assert_hash_partitioned` checks every checkpoint on the driver, including after every iteration, from the executed plan (no Spark job). It fails the run unless the checkpoint reports `hashpartitioning(key, n)` on one of its own output columns. The plan header records it for the full run: links `hashpartitioning(src#0, 128)`, and nodes `hashpartitioning(id#11, 128)` both before iteration 1 and after iteration 20.
- **Why not `cache()` for the links?** A cached plan still shows the original repartition Exchange under `InMemoryRelation`, which makes the proof harder to read. An eager `localCheckpoint` gives a plain scan.
- **Caveat.** `localCheckpoint` blocks live only in executor storage and are not replicated. If an executor is lost, the job fails instead of recomputing. This is why the Dataproc clusters use primary, non-preemptible workers only. The alternative, writing and rereading bucketed tables, survives executor loss but costs a write per iteration. We did not need it, since `localCheckpoint` keeps the partitioning.

---

## 7. Correctness

`make test` runs pytest inside the Spark container (`local[2]`, n = 4). The current result is **45 passed**. The tests use two graphs: a hand-made one (cycle, 2 dangling pages, 2 pages without in-link, a self-loop, a duplicate edge, Nantes) and a seeded random graph with 300 pages, 1,500 edges and 20 % dangling pages. Source: [`tests/test_pagerank.py`](tests/test_pagerank.py).

| Test | What it checks |
|---|---|
| `test_sum_is_one` | exactly 20 iterations, and \|1 − Σr\| < 1e-9 at every one, for PR and PPR |
| `test_matches_numpy_exact_20_steps` | Spark equals a numpy implementation of the same formula, 20 steps, within **1e-12** |
| `test_numpy_reference_differs_from_one_step_less` | the 1e-12 check is sharp enough to catch an off-by-one in the iteration count |
| `test_matches_networkx` | Spark with 200 iterations equals `nx.pagerank(alpha=0.85, personalization=v, dangling=v, tol=1e-12)` within **1e-9**, for PR and PPR |
| `test_dangling_mass_is_redistributed` | D > 0 is logged and redistributed by v |
| `test_single_exchange` | iterations 2 and 3 have exactly one `Exchange hashpartitioning(dst, n)`, no broadcast and no AQE, and both join inputs are checkpointed scans with `hashpartitioning(src\|id, n)` |
| `test_single_exchange_for_int_and_long_inputs` | the plan stays single-Exchange whether the input ids are int or long |
| `test_localcheckpoint_preserves_partitioning` | links, nodes and the final ranks keep `hashpartitioning` after checkpoints |
| `test_exchange_counter_detects_broken_partitioning` | **negative control:** a wrong n, a `long` key or a round-robin repartition gives ≥ 2 Exchanges and is rejected |
| `test_partitioning_guard_rejects_unusable_partitioning` | **negative control:** `assert_hash_partitioned` catches the stripped-cast pitfall |
| `test_join_of_pr_and_ppr_is_co_partitioned` | the PR ⋈ PPR join used for the ratio does not shuffle |
| `test_ratio_threshold_excludes_pages_below_tau` | no page with PPR ≤ τ appears in the ratio ranking |
| `test_no_rdd_or_graphframes_in_src` | no `.rdd`, `parallelize` or GraphFrames in `src/` |

**Σr = 1 in the real runs** (max \|1 − Σr\| over the 20 iterations, from `iterations_<mode>.csv`; the assertion threshold is 1e-9):

| Run | PR | PPR |
|---|---:|---:|
| local_full | 1.797e-12 | 7.105e-15 |
| local_10pct | 8.134e-12 | 1.177e-14 |
| bonus_2008 | 8.640e-13 | 6.439e-15 |

---

## 8. Bonus: 2008 vs 2018

Full write-up: [`docs/bonus_2008.md`](docs/bonus_2008.md). Results: [`results/bonus_2008/`](results/bonus_2008/). The 2008-03-01 snapshot was converted once, like the 2018 one. **Nantes is still id 67453 in 2008.** The run used the same code, d = 0.85, 20 iterations and τ rule, with n = 64.

| | 2008-03-01 | 2018-03-01 |
|---|---:|---:|
| Pages N / links | 3,676,126 / 50,270,571 | 13,685,337 / 163,380,007 |
| Dangling pages | 204,408 (5.6 %) | 16,420 (0.1 %) |
| Redirect-like pages (no in-link, 1 out-link) | 841,696 (23 % of N) | 5,139,233 (38 % of N) |
| PR mass of the pages without in-link | 5.77 % | 5.92 % |
| Nantes out / in degree | 162 / 705 | 585 / 2,769 |
| Pages reachable from Nantes (PPR > 0) | 2,253,750 | 7,805,674 |

The graph grew 3.7× in pages and 3.3× in links in ten years. The redirect-like and reachability figures were computed ad hoc from the saved ranks (see the bonus write-up).

**PR, top 10** (full lists: [`2008`](results/bonus_2008/top20_pr.md), [`2018`](results/local_full/top20_pr.md)):

| # | 2008 | PR × N | 2018 | PR × N |
|---:|---|---:|---|---:|
| 1 | United States | 12,862.0 | United States | 19,363.2 |
| 2 | United Kingdom | 5,191.9 | World War II | 8,965.3 |
| 3 | 2007 | 4,756.6 | United Kingdom | 8,468.2 |
| 4 | Germany | 4,408.0 | Germany | 7,629.9 |
| 5 | 2006 | 4,348.1 | The New York Times | 7,216.4 |
| 6 | England | 4,261.2 | Association football | 7,200.0 |
| 7 | Race and ethnicity in the United States Census | 4,048.7 | List of sovereign states | 7,169.3 |
| 8 | Canada | 3,942.6 | Race and ethnicity in the United States Census | 6,845.1 |
| 9 | 2005 | 3,642.3 | India | 6,729.5 |
| 10 | World War II | 3,325.6 | Canada | 6,413.8 |

- **United States is the center in both years.**
- **2008 has year pages in its top 20:** 2007, 2006, 2005, 2004, 2003 and 2001. In 2008, dates were routinely wikilinked (`[[2007]]`), so every article that mentioned a year linked to it. The convention was later dropped and those links removed. In 2018 these pages rank between about 20,000 and 154,000. This is a change in **editing conventions**, not in importance, and PageRank picks it up directly.
- **2018 newcomers** reflect citation and template links: The New York Times, List of sovereign states, Catholic Church and Association football.

**PPR/PR, top 10, τ = 1/N in both years** (full lists: [`2008`](results/bonus_2008/top20_ratio.md), [`2018`](results/local_full/top20_ratio.md)):

| # | 2008 | PPR/PR | 2018 | PPR/PR |
|---:|---|---:|---|---:|
| 1 | Nantes | 17,193.5 | Nantes | 14,066.5 |
| 2 | Alain Barbe-Torte | 9,005.7 | Brittany (region) | 8,275.6 |
| 3 | Passage Pommeraye | 9,005.7 | Château des Ducs de Bretagne | 8,275.6 |
| 4 | Castle of the Dukes of Brittany | 9,005.7 | Ile de Nantes | 8,275.6 |
| 5 | Nantes cathedral | 9,005.7 | West France | 7,851.3 |
| 6 | Théâtre Graslin | 8,874.3 | Passage Pommeraye | 7,820.7 |
| 7 | Université de Nantes | 8,769.1 | Coupes de France | 7,751.2 |
| 8 | Chronicle of Nantes | 8,768.3 | Palais de la Bourse (Nantes) | 7,512.8 |
| 9 | Notre-Dame-des-Landes | 7,986.0 | Cantons of Nantes | 7,497.7 |
| 10 | Machines of the Isle of Nantes | 7,791.3 | Paul-Louis Rossi | 7,317.5 |

- **The same mechanism.** In both years, the top of the ratio list is pages reached almost only through the Nantes article. Ranks 2–5 in 2008 and 2–4 in 2018 have exactly the PPR and PR of a page whose only in-link is Nantes. Nantes had 162 out-links in 2008 against 585 in 2018, so each such page got a larger share in 2008.
- **Different pages.** Only Nantes and Passage Pommeraye are in both ratio top 20s. 2008 names the mayor of the time, Jean-Marc Ayrault; 2018 names Johanna Rolland. Several 2008 titles look renamed or merged by 2018: "Castle of the Dukes of Brittany" appears to have become "Château des Ducs de Bretagne" (a reading of ranks and titles, not a check against the move log), and "Lucy Schwob" is Claude Cahun's birth name.
- **PPR.** Ten pages are in both PPR top 20s: Nantes, Departments of France, Communes of France, Paris, Loire-Atlantique, Brittany, Pays de la Loire, Latin, United States and Germany. Nantes keeps 17.0 % of the PPR mass in 2008 and 15.2 % in 2018.

---

## 9. How to run

Spark 3.5.10 (Java 17) runs **only in Docker**, because the host's Java is not supported by Spark 3.5. The image `pagerank-spark:3.5` is `apache/spark:3.5.10-java17-python3` plus numpy, networkx, scipy, pandas, pyarrow and pytest. Run everything from **Git Bash**. `make` is a thin wrapper over `scripts/dev.sh`, so `bash scripts/dev.sh <cmd>` works the same without make.

```bash
scripts/download_data.sh                    # 2018 .gz from Zenodo, MD5 checked (add "2008" for the bonus)
make build                                  # build pagerank-spark:3.5
make up WORKERS=2                           # master + 2 workers + spark-client
make test                                   # pytest in the container
# one-time conversion and 10% sample (see docs/data.md for the exact docker run commands):
#   src/prepare_data.py convert --partitions 64
#   src/prepare_data.py sample --fraction 0.1 --seed 42 --partitions 16
make submit ARGS="--input /data/parquet/links_10pct --titles /data/parquet/titles --mode both \
  --iters 20 --partitions 16 --run-label local_10pct --explain --nodes 2"
make down
```

The full 2018 graph needs bigger workers and executors:

```bash
SPARK_WORKER_CORES=6 SPARK_WORKER_MEMORY=6g MASTER_UI_PORT=8090 make up WORKERS=2   # Docker VM with 16 GB
make submit SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g --conf spark.cleaner.periodicGC.interval=2min" \
  ARGS="--input /data/parquet/links --titles /data/parquet/titles --mode both --iters 20 --partitions 128 \
        --run-label local_full --nodes 2 --explain --save-ranks /data/output/full_2018"
```

**`src/main.py` options and outputs:**
- `--mode pr|ppr|both`. With `both`, PR and PPR share one preparation.
- `--explain` saves the plan of iteration 2 and asserts that it has a single `Exchange hashpartitioning(dst, n)`.
- `--save-ranks DIR` writes the full rank tables as Parquet. `python3 -m src.analysis --ranks DIR [--tau ...]` then recomputes the rankings without rerunning PageRank.
- `--out` also accepts `gs://…` URIs; this is how the Dataproc runs write their results.
- Outputs go to `results/<run-label>/`:
  - `top20_{pr,ppr,ratio}.{csv,md}` and `ratio_sensitivity.md`;
  - `iterations_<mode>.csv` (Σr, \|1 − Σr\|, D, seconds);
  - `plan_iteration_<mode>.txt` and `run_info.json`;
  - plus one row per mode in `results/timings.csv`.

**Practical notes:**
- **Data location.** Data lives outside the repo, in a sibling folder `PageRank_data`, mounted at `/data`. `dev.sh` finds it from any worktree. Set `DATA_DIR` to override; with plain `docker compose` you must set it yourself.
- **Port conflicts.** Only one local cluster can hold the UI ports at a time. If another program uses port 8080, set `MASTER_UI_PORT=8090`. The driver UI is on 4040.
- **Executor memory.** `--executor-memory` must not exceed `SPARK_WORKER_MEMORY`. Otherwise the standalone master never starts an executor and the job waits forever.
- **`SUBMIT_OPTS`** is split on spaces, so its values cannot contain spaces.

**Dataproc:** `bash scripts/dataproc_setup.sh`, then `bash scripts/dataproc_all.sh` (with `DRY_RUN=1` to only print the commands). See [`docs/cloud.md`](docs/cloud.md). For a step-by-step reproduction on another GCP project (Cloud Shell, about 2.5 h, about $4), see [`docs/reproduce_gcp.md`](docs/reproduce_gcp.md).

---

## 10. Repository layout

```
src/        config.py (Spark session + mandatory confs), prepare_data.py (gz -> Parquet, sample),
            pagerank.py (PR/PPR), analysis.py (top 20s, ratio, tau), explain_iteration.py,
            main.py (job entry point), timing.py, remote_io.py (gs:// outputs)
tests/      test_pagerank.py, test_analysis.py, test_main.py, test_remote_io.py, test_smoke.py
scripts/    dev.sh (local Docker), download_data.sh, make_test_graphs.py, dataproc_*.sh, plot_cloud_timings.py
docker/     Dockerfile, spark-defaults.conf      (+ docker-compose.yml, Makefile at the root)
results/    local_full/ (README results), local_10pct/, bonus_2008/, plan_iteration.txt, timings.csv
docs/       data.md, results_commentary.md, bonus_2008.md, cloud.md, cloud_runs.md, reproduce_gcp.md
PLAN.md     roadmap and design decisions      AGENTS.md   project rules
```

---

## 11. References

- S. Brin and L. Page. *The Anatomy of a Large-Scale Hypertextual Web Search Engine.* WWW, 1998.
- L. Page, S. Brin, R. Motwani and T. Winograd. *The PageRank Citation Ranking: Bringing Order to the Web.* Stanford technical report, 1999.
- T. H. Haveliwala. *Topic-Sensitive PageRank.* WWW, 2002.
- D. F. Gleich. *PageRank Beyond the Web.* SIAM Review, 2015.
- M. Zaharia et al. *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing.* NSDI, 2012.
- M. Armbrust et al. *Spark SQL: Relational Data Processing in Spark.* SIGMOD, 2015.
- C. Consonni, D. Laniado and A. Montresor. *WikiLinkGraphs: A Complete, Longitudinal and Multi-Language Dataset of the Wikipedia Link Networks.* ICWSM, 2019. Data: [doi:10.5281/zenodo.2539424](https://doi.org/10.5281/zenodo.2539424).
