# PageRank 2026-2027: Wikipedia PageRank & Personalized PageRank from Nantes

**Group:** _TODO: Name 1, Name 2, Name 3_
**Repository:** _TODO: URL_

PySpark DataFrame implementation of PageRank and Personalized PageRank (from *Nantes*, id 67453) on the English Wikipedia link graph (WikiLinkGraphs, 2018-03-01).

- Roadmap: [`PLAN.md`](PLAN.md)
- Contributor and agent rules: [`AGENTS.md`](AGENTS.md)

## How to run

### Local (Docker only)
Spark 3.5.10 (Java 17) runs only in containers: the host's Java is not supported by Spark 3.5.
Image `pagerank-spark:3.5` = `apache/spark:3.5.10-java17-python3` + numpy, networkx, pandas, pyarrow, pytest.

Run everything from **Git Bash**. `make` (GNU make, e.g. `choco install make`) is a thin wrapper over
`scripts/dev.sh`, so `bash scripts/dev.sh <cmd>` works identically without make.

| make | scripts/dev.sh | What it does |
|---|---|---|
| `make build` | `dev.sh build` | Build `pagerank-spark:3.5` |
| `make up WORKERS=2` | `dev.sh up 2` | Master + N workers (fixed 2 cores / 4 GB each) + `spark-client` driver container |
| `make test` | `dev.sh test` | `pytest` inside `spark-client` (local[2]); `PYTEST_ARGS="-v -k smoke"` to filter |
| `make submit ARGS="..."` | `dev.sh submit ...` | `spark-submit --master spark://spark-master:7077 src/main.py ARGS` (`APP=...` to submit another script) |
| `make smoke` | `dev.sh smoke` | Submit `scripts/cluster_smoke.py` to check the workers execute tasks |
| `make shell` / `make logs` / `make ps` | same | Shell in the client, follow logs, list containers |
| `make down` | `dev.sh down` | Stop and remove the containers |

- Master UI: http://localhost:8080, driver UI: http://localhost:4040 (override with `MASTER_UI_PORT` / `DRIVER_UI_PORT`).
  If another program already listens on `127.0.0.1:8080` (e.g. Steam), use `MASTER_UI_PORT=8090 make up`.
  Only one local cluster (one worktree) can hold these host ports at a time.
- `make test` does not need the cluster: tests run on `local[2]` in the running client, or in a throw-away container if the cluster is down.
- The Docker Desktop VM has about 8 GB here, so `WORKERS>2` overcommits memory locally. Local timings are for development only.
- Worker size: `SPARK_WORKER_CORES` (default 2) and `SPARK_WORKER_MEMORY` (default `4g`).
- Data lives outside the repo, in `D:\Codebase\PageRank_data`, mounted at `/data` in every container.
  `dev.sh` finds it at `../PageRank_data` (main checkout) or `../../PageRank_data` (worktrees); set `DATA_DIR` to override.
  With plain `docker compose`, set `DATA_DIR` yourself when running from a worktree.
- The repo is mounted at `/app`; a named volume `spark-scratch` is mounted at `/scratch` (event logs in `/scratch/spark-events`, checkpoints).
- Every session is created through `src/config.get_spark(app, n)`, which always sets
  `spark.sql.adaptive.enabled=false`, `spark.sql.autoBroadcastJoinThreshold=-1` and `spark.sql.shuffle.partitions=n`.

## Data preparation
_TODO: gz → Parquet, cleaning choices, 10% sample_

## Top 20 PageRank: the entity at the center of Wikipedia
_TODO_

## Top 20 PPR from Nantes, and top 20 PPR/PR
_TODO (including the threshold justification and commentary)_

## Execution times (2 / 4 / 6 nodes)
_TODO: preparation vs per-iteration, PR and PPR_

## Execution plan of one iteration & lineage cutting
_TODO_

## Bonus: 2008 vs 2018
_TODO_

## References
See the assignment and `PLAN.md`.
