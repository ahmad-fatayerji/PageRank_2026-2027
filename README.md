# PageRank and Personalized PageRank from Nantes on Wikipedia (PySpark DataFrames)

- **Group:** Ahmad Fatayerji, Ziad Ijja, Mohammad Nour Ali
- **Source code:** https://github.com/ahmad-fatayerji/PageRank_2026-2027
- **Course:** Large Scale Data Management 2026-2027 (P. Molli)

We compute PageRank (PR) and Personalized PageRank (PPR) from **Nantes** (page id 67453) on the English Wikipedia link graph of 2018-03-01 (WikiLinkGraphs). The code uses the **PySpark DataFrame API only**, with no RDDs and no GraphFrames. It runs exactly 20 iterations from r = v. The timings come from GCP Dataproc on 2, 4 and 6 identical nodes; those runs reproduced every top 20 below exactly. Supporting material (tests, local runs, full plan, layout) is in [`docs/details.md`](docs/details.md).

## 1. Method

For every page p, at every iteration, with **d = 0.85**:

```
r(p) ← (1 − d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```

- `deg(u)` is the out-degree of u. `D` is the rank held by pages with **no outgoing link**; it is redistributed according to v, so no mass is lost.
- **N** = number of distinct pages that are the source or the target of a link.
- **PR:** v(p) = 1/N. **PPR:** v(Nantes) = 1, and 0 elsewhere. Both start from **r = v** and run **exactly 20 iterations**.
- After every iteration the job **asserts |1 − Σr| < 1e-9** and logs it. The worst error in the cloud runs was 1.1e-11.

## 2. Data preparation

The 2.4 GB `.gz` **cannot be split**: Spark reads it in one task on one core, whatever the cluster size. We pay that cost **once**: [`src/prepare_data.py`](src/prepare_data.py) converts it to Parquet, which is splittable, with ids as `int`. No other job reads the `.gz`. The 10 % development sample is a seeded edge sample that contains Nantes with out-degree > 0.

| | 2018 full graph | 2018 10 % sample | 2008 (bonus) |
|---|---:|---:|---:|
| Links | 163,380,007 | 16,338,379 | 50,270,571 |
| N (distinct src ∪ dst) | 13,685,337 | 6,172,735 | 3,676,126 |
| Dangling pages (out-degree 0) | 16,420 | 1,286,522 | 204,408 |
| Nantes out / in degree | 585 / 2,769 | 53 / 293 | 162 / 705 |

About 5.1 M pages (38 % of N) have no in-link and a single out-link, and look like redirects. The assignment counts every source or target in N, so they stay.

## 3. Top 20 PageRank

Full 2018 graph. *PR × N* is the rank relative to the average page. Source: [`results/local_full/top20_pr.md`](results/local_full/top20_pr.md).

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

**The center of Wikipedia is United States**, at 19,363 times the average page and more than twice #2, World War II. The rest of the top 20 are countries, large cities (New York City, London) and "infrastructure" pages that templates and citations link en masse: The New York Times (citations), Race and ethnicity in the United States Census (infobox of every US place), Animal (taxoboxes), List of sovereign states. PageRank reflects this link structure more than editorial importance.

## 4. Personalized PageRank from Nantes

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

Nantes itself holds 15.2 % of the mass, because every restart (1 − d = 0.15) lands on it. Next come French administrative hubs that Nantes links to (Departments and Communes of France, Loire-Atlantique, Brittany, Pays de la Loire), **mixed with the global hubs of PR** (World War II, United States, Germany, United Kingdom). So PPR mixes **local relevance with general popularity**.

### 4.2 Top 20 PPR/PR, with PPR > τ = 1/N

Source: [`results/local_full/top20_ratio.md`](results/local_full/top20_ratio.md).

| # | title | PPR/PR | PPR x N | PR x N |
|---:|---|---:|---:|---:|
| 1 | Nantes | 14,066.5 | 2,082,901.0 | 148.08 |
| 2 | Brittany (region) | 8,275.6 | 3,026.4 | 0.37 |
| 3 | Château des Ducs de Bretagne | 8,275.6 | 3,026.4 | 0.37 |
| 4 | Ile de Nantes | 8,275.6 | 3,026.4 | 0.37 |
| 5 | West France | 7,851.3 | 3,026.5 | 0.39 |
| 6 | Passage Pommeraye | 7,820.7 | 3,058.3 | 0.39 |
| 7 | Coupes de France | 7,751.2 | 3,026.5 | 0.39 |
| 8 | Palais de la Bourse (Nantes) | 7,512.8 | 3,226.9 | 0.43 |
| 9 | Cantons of Nantes | 7,497.7 | 3,033.4 | 0.40 |
| 10 | Paul-Louis Rossi | 7,317.5 | 3,029.1 | 0.41 |
| 11 | Fouace | 7,118.4 | 3,027.3 | 0.43 |
| 12 | Île de Nantes | 6,710.9 | 5,623.3 | 0.84 |
| 13 | Tour Bretagne | 6,384.7 | 3,118.4 | 0.49 |
| 14 | Johanna Rolland | 6,230.2 | 3,287.6 | 0.53 |
| 15 | Order of the Ladies of the Cord | 6,075.5 | 3,045.5 | 0.50 |
| 16 | Estuaire (biennale) | 6,070.4 | 3,058.4 | 0.50 |
| 17 | A Little Tour in France | 5,985.8 | 3,028.5 | 0.51 |
| 18 | Timeline of Nantes | 5,738.1 | 3,030.3 | 0.53 |
| 19 | École de design Nantes Atlantique | 5,251.0 | 3,174.3 | 0.60 |
| 20 | Piriac-sur-Mer | 5,241.9 | 3,100.2 | 0.59 |

**Commentary: the differences.** Dividing by PR removes general popularity, and the list changes completely: **only Nantes is in both top 20s**. After Nantes, every page is specific to Nantes:
- monuments and places: Château des Ducs de Bretagne, Île de Nantes, Passage Pommeraye, Palais de la Bourse, Tour Bretagne;
- institutions: Cantons of Nantes, the mayor Johanna Rolland, École de design Nantes Atlantique, the Estuaire biennale;
- food, history and culture: fouace, the Order of the Ladies of the Cord, Timeline of Nantes, *A Little Tour in France*.

These are **pages reached almost only through the Nantes article**: PR barely above the teleport floor (PR × N < 1), PPR over 3,000 times the average. Ranks 2–4 share exactly the values of a page whose **only in-link is Nantes**: PPR = 0.85 × PPR(Nantes) / 585. Several titles (Brittany (region), Ile de Nantes, West France) look like redirects, which typically have no other in-link.

**The threshold τ.** A page with a tiny PPR can get a large ratio if its PR is tiny too, so the ranking keeps only **PPR > τ**, with τ = k/N ("at least k times an average page's share"). The rule, fixed before looking at results, takes the smallest τ in {1, 10, 100, 1000}/N whose top 20 shares at least 15 pages with the top 20 of the next, 10× larger τ. It picks **τ = 1/N = 7.307e-08**. Sensitivity (full table: [`results/local_full/ratio_sensitivity.md`](results/local_full/ratio_sensitivity.md)):

| τ | pages kept | PPR mass kept | overlap with chosen top 20 | overlap with next τ |
|---|---:|---:|---:|---:|
| 0 | 7,805,674 | 1.0000 | 20/20 | 20 |
| **1/N (chosen)** | 876,341 | 0.9371 | 20/20 | 20 |
| 10/N | 137,653 | 0.7819 | 20/20 | 20 |
| 100/N | 12,501 | 0.5394 | 20/20 | 20 |
| 1000/N | 846 | 0.3516 | 20/20 | 1 |
| 10000/N | 13 | 0.1653 | 1/13 | 1 |

Every page has PR ≥ (1 − d)/N, so a page needs PPR > 786/N to reach the top 20 at all. That is why every τ up to 1000/N gives the same list. At 10000/N only 13 pages pass and the list degenerates into the PPR hubs. τ = 1/N removes the 6.9 M reachable pages below the average share (6.3 % of the PPR mass) at no cost to the top 20.

## 5. Execution times (2, 4 and 6 nodes)

GCP Dataproc, Spark 3.5.3, full 2018 graph, 2026-12-06. Every node of every cluster is identical: `n2-standard-4` (4 vCPU, 16 GB), 64 GB pd-balanced disk, CPU platform pinned to **Intel Ice Lake** and checked on every VM before any job ([`docs/cloud_runs.md`](docs/cloud_runs.md)). The master counts in the vCPU total (max 28 ≤ 32). One executor per worker with 4 cores; n = 3 × executor cores partitions.

PR and PPR run as **separate jobs**, so each has its own **data preparation** (read the Parquet, split, `repartition(n, key)`, materialize links and pages), timed apart from the **20 iterations**. Source: [`results/cloud/timings.csv`](results/cloud/timings.csv).

| Workers | vCPU (incl. master) | n | Mode | Preparation (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
|---:|---:|---:|---|---:|---:|---:|---:|
| 2 | 12 | 24 | PR | 184.5 | 57.5 | 50.4 / 63.0 | 1150.1 |
| 2 | 12 | 24 | PPR | 174.3 | 55.6 | 48.8 / 64.1 | 1112.3 |
| 4 | 20 | 48 | PR | 62.5 | 18.8 | 17.4 / 21.6 | 376.5 |
| 4 | 20 | 48 | PPR | 66.1 | 19.8 | 17.8 / 23.3 | 396.9 |
| 6 | 28 | 72 | PR | 66.7 | 16.8 | 15.5 / 22.4 | 336.0 |
| 6 | 28 | 72 | PPR | 75.2 | 18.1 | 15.5 / 23.0 | 361.6 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/cloud/timings_dark.svg">
  <img alt="Bar charts of the Dataproc timings for 2, 4 and 6 workers, PageRank and Personalized PageRank. Data preparation: 184.5 and 174.3 s on 2 workers, 62.5 and 66.1 s on 4, 66.7 and 75.2 s on 6. Mean iteration: 57.5 and 55.6 s, 18.8 and 19.8 s, 16.8 and 18.1 s. Job total: 1342 and 1297 s, 441 and 465 s, 404 and 439 s." src="results/cloud/timings_light.svg">
</picture>

- **2 → 4 workers: about 3× faster with 2× the cores.** On 2 workers the executors spent 17–18 % of task time in garbage collection, against about 4 % on 4 and 6, a sign of memory pressure. That explains part of the gain, not all of it.
- **4 → 6 workers: only 10–12 % faster, and preparation gets slower.** The shuffled data grows with the partition count (16.3 → 20.4 → 22.9 GB per PR job). Once the graph fits in memory, the shuffle dominates each iteration, and more nodes do not shrink it.
- **PR and PPR cost the same per iteration**: same join, same `groupBy`, only v differs.
- Each figure is a single run; iterations vary by about ±15 % within a run. Full commentary: [`docs/details.md`](docs/details.md).

## 6. Execution plan of one iteration and lineage

Physical plan of PR iteration 2 on the full graph (n = 128), saved by `src/main.py --explain`, condensed and annotated. Full file: [`results/local_full/plan_iteration_pr.txt`](results/local_full/plan_iteration_pr.txt). Every cloud run (PR and PPR, 2/4/6 nodes) produced the same operator tree ([`results/cloud/`](results/cloud/)).

```
# spark.sql.adaptive.enabled=false, spark.sql.autoBroadcastJoinThreshold=-1, spark.sql.shuffle.partitions=128
# Exchange operators in this iteration: 1 -> hashpartitioning(dst#1, 128)

* Project (14)                                     r' = 0.15·v + 0.85·(coalesce(s, 0) + v·D)
+- * SortMergeJoin LeftOuter (13)                  ranks.id = sums.dst            (no Exchange)
   :- * Scan ExistingRDD (1)                       ranks, hashpartitioning(id, 128)
   +- * Sort (12)
      +- * HashAggregate (11)                      s = sum of contributions per dst
         +- Exchange (10)                          hashpartitioning(dst, 128)     <- the only shuffle
            +- * HashAggregate (9)
               +- * Project (8)                    (dst, r/deg)
                  +- * SortMergeJoin Inner (7)     links.src = ranks.id           (no Exchange)
                     :- * Scan ExistingRDD (3)     links, hashpartitioning(src, 128)
                     +- * Filter (5)               deg > 0
                        +- * Scan ExistingRDD (4)  ranks, hashpartitioning(id, 128)
```

**No shuffle on the links ⋈ ranks join (7).** Both inputs are already hash-partitioned on the join key with the same n: links by `src` (3), ranks by `id` (4). Spark therefore puts no `Exchange` on either side. This holds because both tables are partitioned with `repartition(n, key)`, with `spark.sql.shuffle.partitions = n`, and with the **same key type (`int`)** on both sides; an `int` and a `long` key hash differently. AQE and broadcast joins are off.

**One Exchange per iteration**, (10): the `groupBy(dst)` that sums the contributions. Its output is already partitioned like the ranks, so the join back (13) does not shuffle either. `--explain` fails the job unless there is exactly one Exchange, and the test `test_single_exchange` checks it too.

**Cutting the lineage: `localCheckpoint(eager=True)` after every iteration.** The new ranks are materialized in executor storage, and the next iteration starts from a plain `Scan ExistingRDD` with no upstream lineage, so the plan does not grow over the 20 iterations. We verified that the checkpoint **keeps the partitioning**: scans (1), (3) and (4) still report `hashpartitioning(…, 128)`, and the job asserts this after every iteration. Since these blocks are not replicated, the clusters use non-preemptible workers only.

## 7. Bonus: 2008 vs 2018

Same code, same d, 20 iterations and τ rule, on the 2008-03-01 snapshot (Nantes is still id 67453). In ten years the graph grew 3.7× in pages (3.7 M → 13.7 M) and 3.3× in links. Full comparison: [`docs/bonus_2008.md`](docs/bonus_2008.md).

**PR, top 10** (full lists: [2008](results/bonus_2008/top20_pr.md), [2018](results/local_full/top20_pr.md)):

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

**The center of Wikipedia has not changed: United States in both years.** The difference is the **year pages** of 2008 (2007, 2006, 2005 …): dates were routinely wikilinked then, a convention later dropped. In 2018 these pages rank between 20,000 and 154,000. This is a change in editing conventions, not in importance. 2018 instead has more citation and template pages (The New York Times, List of sovereign states).

**PPR/PR, top 10, τ = 1/N** (full lists: [2008](results/bonus_2008/top20_ratio.md), [2018](results/local_full/top20_ratio.md)):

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

**The neighborhood of Nantes changed in its pages, not in its shape.** Both years are led by pages reached almost only through the Nantes article, but only Nantes and Passage Pommeraye are in both ratio top 20s. The mayor changed (Jean-Marc Ayrault in 2008, Johanna Rolland in 2018), and some pages appear renamed ("Castle of the Dukes of Brittany", "Château des Ducs de Bretagne"). The plain PPR top 20s are more stable: 10 pages are in both, mostly Nantes' administrative hubs (Departments and Communes of France, Loire-Atlantique, Brittany, Pays de la Loire) plus a few global ones.

## 8. Rerunning the 2/4/6-node tests on GCP

From [Cloud Shell](https://shell.cloud.google.com), where gcloud is preinstalled, on a project with billing enabled (not a Free Trial account, which caps vCPUs at 8). It takes about 2.5 h and about $3 of credits. Every cluster deletes itself at the end.

```bash
git clone https://github.com/ahmad-fatayerji/PageRank_2026-2027.git && cd PageRank_2026-2027
export PROJECT_ID=your-project-id       # bucket: <project>-pagerank; also export BONUS_2008=1 for 2008
bash scripts/dataproc_setup.sh          # APIs, bucket, IAM, quota check, code upload (no VM)
bash scripts/dataproc_prepare.sh        # once: download the .gz, convert to Parquet, 10 % sample
bash scripts/dataproc_run.sh 2          # then 4, then 6: one cluster at a time
```

Results land in `results/cloud/`. Expected values, troubleshooting and cleanup: [`docs/reproduce_gcp.md`](docs/reproduce_gcp.md). The local Docker setup and the tests are described in [`docs/details.md`](docs/details.md).
