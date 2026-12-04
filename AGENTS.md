# AGENTS.md: rules for every agent and contributor

This project computes **PageRank (PR)** and **Personalized PageRank (PPR) from Nantes** on the English Wikipedia link graph (WikiLinkGraphs, 2018-03-01). It is implemented in **PySpark DataFrames**. The full roadmap is in [`PLAN.md`](PLAN.md).

The rules below come straight from the assignment (P. Molli, Large Scale Data Management 2026-2027). They are **non-negotiable**. If a change would break one of them, stop and ask; do not work around it.

---

## 1. Hard rules (from the assignment)

1. **Use the PySpark DataFrame API only.**
   - **No RDDs**: no `.rdd`, `sc.parallelize`, `RDD.mapPartitions`, `RDD.checkpoint` or `partitionBy` on RDDs.
   - **No ready-made implementations**: no GraphFrames, and no networkx/scipy PageRank inside the Spark job.
   - networkx and numpy are allowed **in tests only**, as references.
2. **Use exactly this formula** for every page p at every iteration, with **d = 0.85**:
   ```
   r(p) ← (1 − d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
   ```
   - `deg(u)` is the out-degree of u.
   - `D` is the sum of the ranks of pages with **no outgoing link**. Their mass is **never lost**: it is redistributed according to `v`.
3. **Teleport vector v:**
   - PR: `v(p) = 1/N`, where **N = number of distinct pages that are a source or a target of a link**.
   - PPR: `v(67453) = 1` (Nantes), and `v(p) = 0` everywhere else.
4. **Start from `r = v`** and run **exactly 20 iterations**.
5. **Assert and log `Σ r = 1` at every iteration**, with a tolerance of `1e-9`.
6. **PPR/PR ratio ranking:** rank pages by `PPR(p)/PR(p)` and **exclude pages whose PPR is below an explicit threshold τ**. The value of τ must be justified in the README with a sensitivity table.
7. **Partitioning, which must be proven:**
   - The **links ⋈ ranks join must not shuffle**. Co-partition both sides by hash on the join key with the same number of partitions and the **same key type (`int`)**.
   - There is **exactly one Exchange per iteration**: the `groupBy(dst)` that sums contributions. The `test_single_exchange` test must stay green.
   - DataFrames have no `partitionBy`, so co-partition with `repartition(n, key)` and `spark.sql.shuffle.partitions = n`, or with bucketed tables.
8. **Lineage:**
   - **Cut it at every iteration**, with `localCheckpoint(eager=True)` or by writing and rereading bucketed tables.
   - **Verify** that the method preserves partitioning.
   - **AQE** (`spark.sql.adaptive.enabled=false`) and **auto-broadcast** (`spark.sql.autoBroadcastJoinThreshold=-1`) stay **disabled** for proof and benchmark runs.
9. **Data:**
   - The `.gz` file cannot be split, since a single core reads it. It is converted **once** to Parquet by `src/prepare_data.py`. No other job reads the `.gz`.
   - Develop and validate on the **10% sample** before running on the full data. The sample must contain Nantes with out-degree > 0.
10. **Testing:** validate on a small graph against `networkx.pagerank` (with `personalization` and `dangling`) and an exact numpy 20-step reference **before** scaling up.
11. **Clusters:**
    - Stay within **32 vCPU in total**, master included.
    - The 2-, 4- and 6-node configurations use **identical per-node CPU and RAM**.
12. **Timings:** always report **data preparation** (read, split, partition) separately from **per-iteration** time, for both PR and PPR.
13. **README deliverables:**
    - top 20 PR,
    - top 20 PPR,
    - top 20 PPR/PR, with commentary,
    - the 2/4/6-node timing table,
    - the execution plan of one iteration, with the lineage-cutting method,
    - optionally, the bonus 2008 snapshot,
    - and **the group names (max 3)**.

---

## 2. Required Spark configuration (do not remove)

```python
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", str(n))  # n == repartition count
```

---

## 3. Git workflow: Gitflow with worktrees

| Branch | From | Merges into | Purpose |
|---|---|---|---|
| `main` | — | — | Tagged, deliverable states only (`v0.1-local`, `v1.0-cloud`, `v1.1-bonus2008`) |
| `develop` | `main` | — | Integration branch |
| `feature/<name>` | `develop` | `develop` (`--no-ff`) | One per plan phase or task |
| `release/<x.y>` | `develop` | `main` + `develop` | Final README, results and polish |
| `hotfix/<name>` | `main` | `main` + `develop` | Urgent fix on a delivered state |

**Rules**
- **Never commit directly to `main` or `develop`.** Make all changes on a feature, release or hotfix branch.
- **One worktree per active branch**, kept outside the main checkout:
  ```bash
  git worktree add ../PageRank_wt/<name> -b feature/<name> develop   # start
  # work + commit + test inside ../PageRank_wt/<name>
  git -C ../PageRank_2026-2027 merge --no-ff feature/<name>           # main checkout is on develop
  git worktree remove ../PageRank_wt/<name> && git branch -d feature/<name>
  ```
- The main checkout `D:\Codebase\PageRank_2026-2027` stays on `develop`.
- Commit messages follow Conventional Commits: `feat:`, `fix:`, `test:`, `docs:`, `chore:`, `perf:`, `refactor:`.
- **Merge only when the tests pass** in the container (`make test`).
- **Never commit** data (`data/`, `*.parquet`, `*.gz`), checkpoints, credentials or GCP keys.
- Data is shared across worktrees at `D:\Codebase\PageRank_data`, mounted through `DATA_DIR`.

Planned feature branches:
1. `docker-env`
2. `data-prep`
3. `pagerank-core`
4. `tests`
5. `explain-proof`
6. `analysis`
7. `timing-harness`
8. `readme-results`

Then, for the cloud phase:
- `dataproc-scripts`
- `bonus-2008`

---

## 4. Project layout

```
docker/Dockerfile, docker-compose.yml, Makefile
scripts/          download_data.sh, run_local.sh, dataproc_*.sh
src/              config.py, prepare_data.py, pagerank.py, explain_iteration.py, analysis.py, main.py
tests/            conftest.py, test_pagerank.py
results/          committed outputs (top-20 tables, timings.csv, plan_iteration.txt, screenshots)
README.md, PLAN.md, AGENTS.md
```

## 5. Commands

Spark runs **only in Docker**. The host's Java 27 is not supported by Spark 3.5.

```bash
make up            # start master + workers (WORKERS=N)
make test          # pytest inside the container
make submit ARGS="--mode both --input /data/parquet/links_10pct --partitions 16"
make down
```

## 6. Definition of done (per feature)

- [ ] Hard rules 1–13 are respected, and there is no RDD or GraphFrames usage (`grep -rn "\.rdd\|parallelize\|graphframes" src/` returns nothing).
- [ ] `make test` passes: Σr = 1, numpy exact match, networkx match, and a single Exchange.
- [ ] Results and plan outputs are regenerated in `results/` if the algorithm changed.
- [ ] The README and PLAN.md are updated if behavior or decisions changed.
- [ ] The branch is merged into `develop` with `--no-ff`, and the worktree is removed.
