# PageRank 2026-2027: Wikipedia PageRank & Personalized PageRank from Nantes

**Group:** _TODO: Name 1, Name 2, Name 3_
**Repository:** _TODO: URL_

PySpark DataFrame implementation of PageRank and Personalized PageRank (from *Nantes*, id 67453) on the English Wikipedia link graph (WikiLinkGraphs, 2018-03-01).

- Roadmap: [`PLAN.md`](PLAN.md)
- Contributor and agent rules: [`AGENTS.md`](AGENTS.md)

## How to run

### Local (Docker only)
Spark 3.5.10 (Java 17) runs only in containers: the host's Java is not supported by Spark 3.5.
Image `pagerank-spark:3.5` = `apache/spark:3.5.10-java17-python3` + numpy, networkx, scipy (needed by `nx.pagerank`), pandas, pyarrow, pytest.

Run everything from **Git Bash**. `make` (GNU make, e.g. `choco install make`) is a thin wrapper over
`scripts/dev.sh`, so `bash scripts/dev.sh <cmd>` works identically without make.

| make | scripts/dev.sh | What it does |
|---|---|---|
| `make build` | `dev.sh build` | Build `pagerank-spark:3.5` |
| `make up WORKERS=2` | `dev.sh up 2` | Master + N workers (2 cores / 4 GB each by default, see `SPARK_WORKER_*` below) + `spark-client` driver container |
| `make test` | `dev.sh test` | `pytest` inside `spark-client` (local[2]); `PYTEST_ARGS="-v -k smoke"` to filter |
| `make submit ARGS="..."` | `dev.sh submit ...` | `spark-submit --master spark://spark-master:7077 src/main.py ARGS` (`APP=...` to submit another script) |
| `make smoke` | `dev.sh smoke` | Submit `scripts/cluster_smoke.py` to check the workers execute tasks |
| `make shell` / `make logs` / `make ps` | same | Shell in the client, follow logs, list containers |
| `make down` | `dev.sh down` | Stop and remove the containers |

- Master UI: http://localhost:8080, driver UI: http://localhost:4040 (override with `MASTER_UI_PORT` / `DRIVER_UI_PORT`).
  If another program already listens on `127.0.0.1:8080` (e.g. Steam), use `MASTER_UI_PORT=8090 make up`.
  Only one local cluster (one worktree) can hold these host ports at a time.
- `make test` does not need the cluster: tests run on `local[2]` in the running client, or in a throw-away container if the cluster is down.
- Local timings are for development only. With the default worker size (2 cores / 4 GB), `WORKERS>2` overcommits a Docker VM of 8 GB.
- Worker size: `SPARK_WORKER_CORES` (default 2) and `SPARK_WORKER_MEMORY` (default `4g`), read by `up`, e.g.
  `SPARK_WORKER_CORES=6 SPARK_WORKER_MEMORY=6g make up WORKERS=2` (`dev.sh up` prints the size it used).
- Extra `spark-submit` options: `SUBMIT_OPTS` (env or make variable) is inserted before the application by `submit` and `smoke`,
  e.g. `SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g --conf spark.cleaner.periodicGC.interval=2min"`.
  It is split on spaces, so values cannot contain spaces. Unset, the command is unchanged.
  `--executor-memory` must not exceed `SPARK_WORKER_MEMORY`, otherwise the standalone master never starts an executor and the job waits forever.
- Data lives outside the repo, in `D:\Codebase\PageRank_data`, mounted at `/data` in every container.
  `dev.sh` uses `DATA_DIR` if set; otherwise it locates the main checkout with `git rev-parse --git-common-dir`
  (same answer from every worktree) and uses its sibling `PageRank_data`. It stops with an error if that folder
  does not exist, instead of letting Docker mount a new empty one. `dev.sh datadir` prints the resolved path.
  With plain `docker compose`, set `DATA_DIR` yourself when running from a worktree.
- The repo is mounted at `/app`; a named volume `spark-scratch` is mounted at `/scratch` (event logs in `/scratch/spark-events`, checkpoints).
- Every session is created through `src/config.get_spark(app, n)`, which always sets
  `spark.sql.adaptive.enabled=false`, `spark.sql.autoBroadcastJoinThreshold=-1` and `spark.sql.shuffle.partitions=n`.

### The PageRank job (`src/main.py`)
```bash
make up WORKERS=2
make submit ARGS="--input /data/parquet/links_10pct --titles /data/parquet/titles --mode both \
  --iters 20 --partitions 16 --run-label local_10pct --explain --nodes 2"
```
- The links are read and prepared once by `prepare_graph`. With `--mode both`, PR and PPR share that preparation.
- `--explain` saves the plan of iteration 2 and asserts that it has a single `Exchange hashpartitioning(dst, n)`.
- `--nodes` and `--cores` are metadata for the timings. By default they are detected from the running executors.
- Outputs:
  - `results/<run-label>/`: `top20_pr`, `top20_ppr` and `top20_ratio` as `.csv` and `.md`, plus `ratio_sensitivity.md`, `iterations_<mode>.csv` (Σr, |1−Σr|, D and seconds per iteration), `plan_iteration_<mode>.txt` and `run_info.json`.
  - `results/timings.csv`: one row per run and mode.
- `--out` may be a URI such as `gs://bucket/results/6w`. The files are then written on the driver and uploaded at the end (`src/remote_io.py`), with one `timings.csv` per run. This is how the Dataproc runs work; see [`docs/cloud.md`](docs/cloud.md).
- Full 2018 graph on the local cluster (development run, label `local_full`, **not** part of the 2/4/6-node comparison;
  results in [`results/local_full/`](results/local_full/), draft commentary in [`docs/results_commentary.md`](docs/results_commentary.md)):
  ```bash
  SPARK_WORKER_CORES=6 SPARK_WORKER_MEMORY=6g MASTER_UI_PORT=8090 make up WORKERS=2   # Docker VM with 16 GB
  make submit SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g --conf spark.cleaner.periodicGC.interval=2min" \
    ARGS="--input /data/parquet/links --titles /data/parquet/titles --mode both --iters 20 --partitions 128 \
          --run-label local_full --nodes 2 --explain --save-ranks /data/output/full_2018"
  ```
  With 2 GB executors and n = 32, the preparation ran out of memory. With 5 GB executors and n = 128, about 1.3 M edges per partition, it completes:
  prep 77 s, then about 28 s per iteration.
  `spark.cleaner.periodicGC.interval` lets the driver's ContextCleaner drop the checkpoints and shuffle files of finished iterations sooner.
- `--save-ranks DIR` writes the full rank tables as Parquet, which are not committed. `python3 -m src.analysis --ranks DIR ...` then recomputes the rankings, for example with another `--tau`, without rerunning PageRank.
- `results/timings.csv` columns:
  - `prep_s`: read Parquet, partition and materialise links and nodes.
  - `prep_shared`: true when PR and PPR reused the same preparation. Count `prep_s` once per run.
  - `init_s`: v, r = v and the first Σr check.
  - `iter_1..iter_20`: the wall time of each iteration (step, eager checkpoint, Σr and D job).
  - `iter_mean_s`, `iter_total_s` and `total_s` (= prep + init + iterations).

## Data preparation
_TODO: gz → Parquet, cleaning choices, 10% sample_

## Top 20 PageRank: the entity at the center of Wikipedia
_TODO_

## Top 20 PPR from Nantes, and top 20 PPR/PR
_TODO (including the threshold justification and commentary)_

## Execution times (2 / 4 / 6 nodes)
_TODO: preparation vs per-iteration, PR and PPR_

## Execution plan of one iteration & lineage cutting
Generated by `python3 -m src.explain_iteration` (or `APP=src/explain_iteration.py make submit ARGS="--input ... --partitions n"`) into [`results/plan_iteration.txt`](results/plan_iteration.txt). The script asserts that the plan contains **exactly one Exchange**, `hashpartitioning(dst, n)`.
- `links(src int, dst int)`: `repartition(n, "src")`, sorted by `src`, then `localCheckpoint(eager=True)` once.
- `nodes(id int, deg int, v, r)`: `repartition(n, "id")`, sorted by `id`, with `spark.sql.shuffle.partitions = n`. Both joins (`links.src = nodes.id` and `nodes.id = sums.dst`) are therefore co-partitioned and do not shuffle.
- **Lineage cut:** `localCheckpoint(eager=True)` after every iteration. In Spark 3.5.10 the checkpointed plan keeps `hashpartitioning(id, n)` and the sort order. This was checked in the plan and by `tests/test_pagerank.py`, so neither the links side nor the ranks side is re-shuffled or re-sorted.
- _TODO (readme-results): plan on the full data and Spark UI screenshots._

## Bonus: 2008 vs 2018
Draft in [`docs/bonus_2008.md`](docs/bonus_2008.md); results in [`results/bonus_2008/`](results/bonus_2008/).
- **Data:** 2008-03-01 has N = 3,676,126 pages and 50,270,571 links. Nantes is still id 67453.
- **Center:** United States is #1 PR in both 2008 and 2018. In 2008 the year pages (2007, 2006, 2005 …) are in the top 20, because dates were wikilinked at the time.
- **Nantes:** the PPR/PR top 20 is again made of pages reached almost only through the Nantes article. Only Nantes and Passage Pommeraye are in both lists.

## References
See the assignment and `PLAN.md`.
