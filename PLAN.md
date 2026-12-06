# PageRank 2026-2027: Project Plan (local first, then GCP Dataproc)

## Context
This plan covers Pascal Molli's assignment for the Large Scale Data Management course: classic PageRank (PR) and Personalized PageRank (PPR) from **Nantes (id 67453)**. Both run on the English Wikipedia link graph (WikiLinkGraphs, 2018-03-01). The rules are:
- Use **PySpark DataFrames only**: no RDDs and no GraphFrames.
- Run exactly **20 iterations**, starting from r = v.
- **Prove** that the links/ranks join does not shuffle.
- Cut the lineage at each iteration.
- Time runs on 2, 4 and 6 nodes (≤ 32 vCPU in total).
- Write everything up in a README on GitHub, with the group names.

The repo (`D:\Codebase\PageRank_2026-2027`) is empty. All code and correctness work happens **locally** in a Docker Spark cluster first. Only the scaling runs and the full dataset move to **GCP Dataproc** later.

Formula used everywhere, with d = 0.85, deg(u) = out-degree of u, and D = sum of the ranks of dangling pages:
```
r(p) ← (1 − d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```
- PR: v(p) = 1/N, where N = |distinct(src ∪ dst)|.
- PPR: v(Nantes) = 1, and 0 for every other page.

---

## Phase −1: Repo bootstrap, AGENTS.md and the Gitflow + worktree workflow

> **Superseded (2026-12-06):** the project now works directly on `main`; `develop`, the feature/release branches and the release tags were removed. See AGENTS.md §3. The plan below is kept as history.

### Git bootstrap
The repo has no commits yet.
1. On `main`, create the initial commit with `README.md` (stub with group names), `PLAN.md` (this plan), `AGENTS.md` and `.gitignore`.
2. Create `develop` from `main`.

### Gitflow conventions (written into AGENTS.md)
| Branch | Created from | Merges into | Purpose |
|---|---|---|---|
| `main` | — | — | Only tagged, deliverable states (`v0.1-local`, `v1.0-cloud`, `v1.1-bonus2008`) |
| `develop` | `main` | — | Integration branch |
| `feature/<name>` | `develop` | `develop` (`--no-ff`) | One per plan phase or task |
| `release/<x.y>` | `develop` | `main` + `develop` | README, results and final polish |
| `hotfix/<name>` | `main` | `main` + `develop` | Urgent fixes to a delivered state |

- Never commit directly to `main` or `develop`.
- Commit messages follow Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`).
- A feature merges only when `pytest` passes in the container and, for changes to the algorithm, the single-Exchange test passes.

Planned feature branches, in order:
1. `feature/docker-env`
2. `feature/data-prep`
3. `feature/pagerank-core`
4. `feature/tests`
5. `feature/explain-proof`
6. `feature/analysis`
7. `feature/timing-harness`
8. `feature/readme-results`

Later, for the cloud phase:
- `feature/dataproc-scripts`
- `feature/bonus-2008`

### Worktrees: one per active branch, kept outside the repo folder
```
git worktree add ../PageRank_wt/<name> -b feature/<name> develop   # start work
# ... work, commit, run tests inside that worktree ...
git checkout develop && git merge --no-ff feature/<name>           # from the main checkout
git worktree remove ../PageRank_wt/<name> && git branch -d feature/<name>
```
- `D:\Codebase\PageRank_2026-2027` stays on `develop`. All feature work happens in `D:\Codebase\PageRank_wt\<name>`.
- `data/` is large and gitignored. Instead of a copy per worktree, it lives in a shared location, `D:\Codebase\PageRank_data`, mounted by docker-compose through an env var (`DATA_DIR`). Each worktree reuses it.
- Parallel features, for example `tests` and `analysis`, each get their own worktree, so they never share a working tree.

### AGENTS.md: hard rules taken from the assignment (non-negotiable for any agent or contributor)
1. Use the **PySpark DataFrame API only**. **No RDDs**: no `.rdd`, `sc.parallelize`, `mapPartitions` on RDDs or RDD checkpointing. **No ready-made graph libraries** such as GraphFrames, and no `networkx` inside the Spark job; networkx is allowed in tests only.
2. The formula must be exactly `r(p) ← (1−d)·v(p) + d·(Σ_{u→p} r(u)/deg(u) + v(p)·D)`, with **d = 0.85** and the dangling mass D redistributed according to v. Never drop it.
3. PR uses `v = 1/N`, where N = |distinct(src ∪ dst)|. PPR uses `v(Nantes=67453) = 1` and 0 elsewhere.
4. Start from **r = v**, run **exactly 20 iterations**, and assert and log **Σ r = 1** at every iteration.
5. **Exactly one Exchange per iteration**, the `groupBy(dst)` one. The links/ranks join must be co-partitioned with no shuffle. Every change to the algorithm must keep the `test_single_exchange` test green.
6. **Cut the lineage at each iteration** (localCheckpoint or bucketed tables) and verify that partitioning is preserved. AQE and auto-broadcast stay disabled for the proof runs.
7. Never process the `.gz` in the main jobs. Convert it once to Parquet, and use the 10% sample first.
8. The ratio ranking must use an explicit, justified PPR threshold.
9. Test on a small graph against networkx and a numpy reference before scaling up.
10. Cloud clusters must stay within **32 vCPU in total**. The 2, 4 and 6 node configurations use **identical per-node hardware**.
11. The README must contain the required sections and **the group names**.
12. Follow the workflow rules: Gitflow branches, one worktree per feature, no direct commits to `main` or `develop`, tests pass before merging, and no data files or credentials in git.

AGENTS.md also lists:
- the project layout,
- the run and test commands (`make up`, `make test`, `make submit`),
- the Spark configs that must stay set (`spark.sql.adaptive.enabled=false`, `autoBroadcastJoinThreshold=-1`, `shuffle.partitions=n`),
- a "definition of done" checklist per feature.

## Phase 0: Local environment (Docker)
The host has Java 27, which PySpark does not support, so Spark runs only in containers.
- `docker/Dockerfile`: based on `apache/spark:3.5.x-python3` (Java 17), plus `numpy` and `networkx` for the tests. Pin **Spark 3.5.x** to match Dataproc image 2.2.
- `docker-compose.yml`: 1 master plus N workers, with **fixed** `SPARK_WORKER_CORES` and `SPARK_WORKER_MEMORY` per worker (for example 2 cores / 4 GB). Scale with `--scale spark-worker=N`.
- Mount `./data` and `./src` into the containers. Expose the Spark UI on 8080 (master) and 4040 (driver).
- `Makefile` or `scripts/*.sh` targets: `up`, `down`, `submit`, `test`.
- `requirements-dev.txt` for host-side tooling (pytest, networkx, numpy, pandas).
- `.gitignore`: `data/`, `spark-warehouse/`, checkpoints, `*.parquet`.

## Phase 1: Data acquisition and preparation (one-time job)
1. `scripts/download_data.sh`: fetch `enwiki.wikilink_graph.2018-03-01.csv.gz` (2.4 GB) from Zenodo 10.5281/zenodo.2539424 into `data/raw/`. Disk space is fine: D: has 175 GB free.
2. **Answer to "the .gz isn't splittable":** `src/prepare_data.py` reads the gzip once, which uses only one core, and immediately writes **splittable Parquet**. Every later job reads only the Parquet.
   - CSV options: `sep="\t"`, `header=True`, `quote=""`. Titles contain `"`, so no quote character may be set.
   - Use an **explicit schema** so ids are typed as integers.
   - **Drop malformed or null ids** and log how many rows were dropped.
   - **One id type everywhere (`int`)**. Int and long keys hash differently, which would silently break co-partitioning.
   - Outputs:
     - `data/parquet/links/` with `(src int, dst int)` only.
     - `data/parquet/titles/` with `(id int, title string)`, built from the distinct src and dst titles.
   - Graph cleanup, documented in the README: deduplicate `(src, dst)` pairs and keep self-loops. Apply the same choice in the networkx tests, since `DiGraph` collapses duplicate edges.
3. **10% sample** (`--fraction 0.1 --seed 42`): a seeded edge sample written to `data/parquet/links_10pct/`. The script asserts that Nantes (67453) is present **and has out-degree > 0**. Otherwise PPR degenerates, and the script retries with a different seed or adds back Nantes's out-edges.
4. Write a tiny hand-made graph and a synthetic random graph (a few thousand nodes) to `data/test/` for development.

## Phase 2: Core algorithm (`src/pagerank.py`)
There is a single function, `run_pagerank(spark, links, v_mode, iters=20, num_partitions=n)`. PR and PPR share the same code path and differ only in the `v` column.

**Tables**
- `links(src, dst)`: `repartition(n, "src")`, then cached.
- `nodes(id, deg, v, r)`: built from distinct(src ∪ dst) joined with out-degrees (deg = 0 for dangling pages), then `repartition(n, "id")`.
  - Pages with **no in-links** stay in `nodes`, so they still receive the teleport term.

**One iteration**
1. `contribs = links.join(nodes.filter(deg>0), links.src == nodes.id)`. Both sides are hash-partitioned on the key with the same n, so this join must not shuffle. Each row then becomes `(dst, r/deg)`.
2. `sums = contribs.groupBy("dst").agg(sum)`. This is the **one allowed Exchange**. Setting `spark.sql.shuffle.partitions = n` makes its output come out already partitioned on n.
3. `D = Σ r over deg==0`: a scalar computed as a small separate job and passed in as a literal.
4. `nodes' = nodes.join(sums renamed dst→id, "id", "left")`, then `r = (1−d)·v + d·(coalesce(s,0) + v·D)`. This join is also co-partitioned.
5. **Lineage cut:** `nodes = nodes'.localCheckpoint(eager=True)`. An eager checkpoint also materializes the iteration, which makes per-iteration timing accurate. There is no RDD round-trip, since RDDs are banned.
6. Assert `|Σ r − 1| < 1e-9` and log it at every iteration, as the spec asks.

**Spark configs needed for the no-shuffle proof**
- `spark.sql.adaptive.enabled=false` (or at least coalescePartitions and skewJoin disabled).
- `spark.sql.autoBroadcastJoinThreshold=-1`, so that small samples don't switch to a broadcast join and invalidate the proof.
- `spark.sql.shuffle.partitions=n`, equal to the repartition count. Take n ≈ 2–3× the total cores.

**Proof step (verify, don't assume)**
- `src/explain_iteration.py` dumps `explain("formatted")` for iteration ≥ 2, after a checkpoint, to `results/plan_iteration.txt`. It also counts the `Exchange` nodes and asserts **exactly 1**: `hashpartitioning(dst, n)`.
- Check that `localCheckpoint` keeps `outputPartitioning`, by confirming there is no Exchange on the `id` side of either join.
- **Verified (Spark 3.5.10, `feature/pagerank-core`):** `localCheckpoint(eager=True)` keeps both `outputPartitioning` and `outputOrdering` (`Scan ExistingRDD ... hashpartitioning(id, n), [id ASC]`). The fallback below is therefore not needed. Implementation decisions:
  - `links` is persisted with `repartition(n, "src").sortWithinPartitions("src").localCheckpoint(eager=True)` rather than `cache()`. A cached plan's explain output would still show the original repartition Exchange, and the sort removes the per-iteration Sort on the links side. `nodes` is sorted by `id` in the same way.
  - Pitfall: on an input that is already `int`, `cast("int").alias("src")` becomes a redundant alias that the optimizer strips. The checkpoint then reports `hashpartitioning` on the pre-alias attribute, so the join re-shuffles links. `partition_links` casts only non-int columns, and `assert_hash_partitioned` checks every checkpoint at the driver.
  - D and Σr come from one small aggregation job after each checkpoint (a scalar, passed to the next iteration as a literal). That job has its own `Exchange SinglePartition`, which is not part of the join plan.
- **Fallback** if partitioning is not preserved:
  - Write `links` and `nodes` as **bucketed tables** (`bucketBy(n, key)`) and reread them each iteration. The read cuts the lineage and keeps the bucket partitioning.
  - Or re-apply `repartition` only on the side that is already partitioned. Spark elides that repartition when partitioning matches.
- Screenshots of the Spark UI SQL tab go to `results/`.

**Ranking outputs** (`src/analysis.py`)
- Top 20 PR and top 20 PPR, joined with `titles`.
- **PPR/PR ratio:** filter on `PPR > τ`. The script prints a **sensitivity table** over several thresholds to justify the choice in the README. The first idea was τ = 10/N_reachable or a top-K by PPR; it was superseded by the stability rule below, and both remain rows of the table.
- Save as CSV and Markdown in `results/`.
- **Implemented (`feature/analysis-timing`):**
  - Rankings are `orderBy(r desc, id asc).limit(k)`; titles come from one filtered scan (`id IN (...)`) for every printed id.
  - PR ⋈ PPR on `id` uses the two final checkpoints, both `hashpartitioning(id, n)`, so it is a sort-merge join with no Exchange (tested). It runs once after the iterations and is outside the per-iteration proof.
  - Thresholds are multiples of the run's own 1/N. Sensitivity rows: `0` (no threshold, reference only), `1/N, 10/N, 100/N, 1000/N, 10000/N`, `10/Nreach` and `top1000`. The default is chosen only from the `1/N … 1000/N` grid.
  - The default τ rule was fixed before looking at results: the smallest τ on the k/N grid whose ratio top-20 shares ≥ 15/20 pages with the top-20 of the next (10× larger) τ. If none qualifies, fall back to 100/N. `--tau` overrides it.
  - Since PR(p) ≥ (1−d)/N, PPR/PR ≤ PPR·N/(1−d), so a page needs PPR > ratio₂₀·(1−d)/N to enter the top-20. Any τ below that leaves the top-20 unchanged. On the 10% sample this bound is about 1,041/N; the top-20 first changes at 10000/N.
  - `ratio_sensitivity.md` holds the table (pages kept, PPR mass kept, overlaps, min PPR·N, low-PPR count, the top-20 titles per τ) and a generated justification paragraph.

## Phase 3: Tests (`tests/`, pytest inside the container)
- Use a small graph with **dangling nodes**, **nodes with no in-links**, a self-loop and a cycle.
- `test_sum_is_one`: Σ r = 1 at every iteration, for both PR and PPR.
- **Exact check:** a numpy reference that runs the same formula for exactly 20 steps must match Spark within 1e-12.
- **networkx check:** `nx.pagerank(G, alpha=0.85, personalization=..., dangling=v, tol=1e-12, max_iter=1000)` must match Spark run with a high iteration count, such as 200. Pass `dangling=v` explicitly so networkx redistributes dangling mass according to v, as the spec does.
- `test_single_exchange`: parse the explain string and assert exactly 1 Exchange per iteration.
- `test_ppr_ratio_threshold`: no page below τ appears in the ratio ranking.

## Phase 4: Local runs on the 10% sample
- `src/main.py --input … --mode pr|ppr|both --iters 20 --partitions n --out results/…`
- Timing harness, written to `results/timings.csv` with run_id, mode, nodes, cores, partitions, prep_s, and per-iteration seconds:
  - **prep** = read Parquet + repartition + cache + `count()`.
  - **per iteration** = time of each checkpointed iteration.
  - **Implemented:** `src/timing.py` writes one row per (run, mode). Its columns are `run_id, timestamp, label, input, mode, master, spark_version, nodes, executors, cores_total, partitions, n_nodes, n_links, prep_s, prep_shared, init_s, iter_1..iter_20, iters, iter_mean_s, iter_total_s, total_s`.
    - With `--mode both`, PR and PPR share one `prepare_graph`, so `prep_shared=True`. Count `prep_s` once per run.
    - `iterations_<mode>.csv` logs Σr, |1−Σr|, D and the seconds of each iteration.
    - `run_info.json` records the config, the chosen τ and the plan check.
- Run on the 10% sample with 2 local workers. Validate the top-20 sanity (expect pages like United States and France in PR, and Pays de la Loire/Loire-Atlantique-like pages in PPR), the sum-to-one log, and the plan.
- Try the **full dataset locally once**, if memory allows, to find memory and partition settings before paying for cloud time. Local timings are **not** used for the 2/4/6 comparison.
  - **Done** (`results/local_full/`): 2 workers × (6 cores, 6 GB), 5 GB executors, 3 GB driver, n = 128. Prep 77 s, about 28 s per iteration, max |1−Σr| = 1.8e-12, 1 Exchange per iteration. n = 32 with 2 GB executors had run out of memory in the preparation.

## Phase 5: README skeleton (filled in progressively)
1. Group names (max 3) and the repo URL.
2. How to run (Docker locally, Dataproc).
3. Data prep: the gz→Parquet answer, dedup/self-loop choices, and the 10% sample.
4. Top 20 PR: what is the entity at the center of Wikipedia?
5. Top 20 PPR from Nantes, top 20 PPR/PR, a justification of the threshold, and a comment on the differences.
6. Timing table for 2/4/6 nodes × PR/PPR, with prep separated from per-iteration time.
7. Execution plan of one iteration (a single Exchange) and the lineage-cutting method, including the AQE and broadcast settings.
8. Bonus: 2008 vs 2018.
9. References.

## Repo layout
```
docker/Dockerfile, docker-compose.yml, Makefile
scripts/download_data.sh, scripts/run_local.sh
src/prepare_data.py, src/pagerank.py, src/analysis.py, src/explain_iteration.py, src/main.py, src/config.py
tests/test_pagerank.py, tests/conftest.py
results/            (csv/md/plan txt, committed)
data/               (gitignored)
README.md, PLAN.md, AGENTS.md, .gitignore
```

---

## Phase 6 (later): Cloud on GCP Dataproc
Runbook: [`docs/cloud.md`](docs/cloud.md). Scripts: `scripts/dataproc_{setup,prepare,run,collect,all}.sh`, settings in `scripts/dataproc_env.sh` (from the `.example`), all with `DRY_RUN=1`.
Decisions taken (branch `feature/dataproc-scripts`):
- `n2-standard-4` master and workers, image `2.2-debian12`, 100 GB pd-balanced, primary workers only, `--max-idle 30m --max-age 4h`.
- Pinned executors: 1 per worker × 4 cores, 8g + 2g overhead, dynamic allocation off; `n = 3 × cores` (24/48/72). The script checks `executors`/`cores_total` in `run_info.json`.
- 10 % `--mode both --explain` sanity job first on each config, then separate `--mode pr` and `--mode ppr` full jobs (prep timed per mode).
- `.gz` streamed Zenodo → GCS by a job on the prep cluster (`scripts/dataproc_fetch.py`, MD5 checked), converted once there.
- Outputs to `gs://` through `src/remote_io.py`, pulled into `results/cloud/<N>w/`.

Original outline:
- **Bucket:** upload the raw `.gz` once, run `prepare_data.py` once on Dataproc, and keep the Parquet (full data and 10%) in GCS.
- **Cluster shapes, same hardware per worker:**
  - The 32-vCPU quota must cover the master as well as the workers. 6 workers × 4 vCPU (`n2-standard-4` or `e2-standard-4`) + a 4-vCPU master = 28 vCPU, which fits.
  - Configurations: 2, 4 and 6 workers at 4 vCPU each, with image 2.2 (Spark 3.5).
  - `n = 2–3 × total worker cores`, set per cluster size.
- `scripts/dataproc_*.sh`: create the cluster, submit the jobs (`gcloud dataproc jobs submit pyspark`), collect timings and the explain output to GCS, then delete the cluster to save credits.
- Run the 10% data first, then the full data, for PR and PPR on each cluster size. Capture Spark UI and history-server screenshots.
- **Bonus:** download the 2008 snapshot, check that id 67453 is still Nantes there, rerun both computations, and compare.
  - **Done locally** (`results/bonus_2008/`, `docs/bonus_2008.md`). The MD5 matches, and 67453 is "Nantes" in 2008 (out/in degree 162/705). PR and PPR ran on the local 2-worker cluster with n = 64: max |1−Σr| = 8.6e-13, 1 Exchange per iteration.

## Verification checklist
- [ ] `pytest` passes in the container: numpy exact match, networkx match, Σr = 1, and 1 Exchange.
- [ ] `results/plan_iteration.txt` shows only `Exchange hashpartitioning(dst, n)` per iteration, with no Exchange on either join's `id`/`src` side.
- [ ] The 10% run produces sensible top 20s and a sum-to-one log over 20 iterations.
- [ ] `timings.csv` separates prep time from per-iteration time.
- [ ] The README has every required section and the group names.

## First steps after approval
1. Write `PLAN.md` (this plan), `AGENTS.md`, `.gitignore` and a stub `README.md`.
2. Make the initial commit on `main`, then create `develop`.
3. Create the first worktree, `feature/docker-env`, and start Phase 0.
