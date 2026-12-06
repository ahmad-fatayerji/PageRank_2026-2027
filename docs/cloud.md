# Cloud runs on GCP Dataproc

Phase 6 of [`PLAN.md`](../PLAN.md). This page is the runbook for the 2/4/6-worker timing
experiment. The scripts are in `scripts/dataproc_*.sh`. Every script accepts `DRY_RUN=1`,
which prints the `gcloud` commands without running them, so you can review a whole run first.

> **Before you spend credits:** prices, quotas, image contents and gcloud flags below were
> written without access to the GCP documentation or a GCP project. Every such value is
> marked **(verify)**. Check those values, then do one dry run, before the first real command.

## 1. Design

| Decision | Choice | Why |
|---|---|---|
| Cluster sizes | 1 master + 2, 4 or 6 workers | Rule 11: at most 32 vCPU **including the master**. The largest cluster is 7 × 4 = 28 vCPU. |
| Machine type | `n2-standard-4` (4 vCPU, 16 GB) for the master and every worker | All three configs use identical hardware per node. N2 gives more consistent performance than E2, though it can still land on different Intel generations, so `dataproc_run.sh` records the CPU platform of every VM in `results/cloud/<N>w/cpu_platform_*.csv`. E2 is cheaper, but its VMs can land on different CPU platforms from run to run. You can switch with `WORKER_MACHINE_TYPE`. |
| CPU platform | `Intel Ice Lake` on every VM of every cluster (prep, 2w, 4w, 6w): `--master/worker-min-cpu-platform` | N2 VMs can land on Cascade Lake or Ice Lake (the first prep attempt got Cascade Lake). Ice Lake is the newest N2 platform, so the minimum pins it exactly. After creating a cluster, `record_specs` writes `results/cloud/<N>w/specs_*.{csv,md}` (machine type, vCPU, RAM, CPU platform, disk type and size, zone, image) and `cluster_config_*.yaml`, and **aborts before any job** if two VMs differ or the platform is not Ice Lake. |
| Workers | Primary, non-preemptible only (`--num-secondary-workers=0`) | `localCheckpoint` keeps the blocks on the executors. If an executor is lost, the lineage is gone and the job aborts. |
| Image | `2.2-debian12`: Spark 3.5.x, Java 11, Python 3.11 **(verify)** | Same Spark minor version as the local Spark 3.5.10. Each run records the exact `spark.version` in `run_info.json` and in the plan header. |
| Disks | 64 GB `pd-balanced` on every node | Identical across configs. 64 GB because the project's `SSD_TOTAL_GB` quota is 500 GB (7 × 64 = 448). The disk is identical on every node of every config, which is what comparability needs. No run spilled to disk (Spark event logs). We chose `pd-balanced` over `pd-standard` because it is SSD-backed. |
| Executors | Pinned. Dynamic allocation off; 1 executor per worker with 4 cores, 8g heap and 2g overhead; `spark.executor.instances = workers` | A fixed layout makes the 2/4/6 timings comparable. YARN gets 12 GB per worker (`yarn.nodemanager.resource.memory-mb`). 8g + 2g + 1g for the YARN application master fits. The job waits for every executor before it starts (`minRegisteredResourcesRatio=1.0`). After each job, the script checks `executors` and `cores_total` in `run_info.json` and aborts if YARN started fewer executors. |
| Partitions | `n = 3 × executor cores` = 24, 48 or 72 | Two to three tasks per core. `spark.sql.shuffle.partitions = n`, the same value as the repartition count. |
| Spark settings | AQE off, auto-broadcast `-1`, `shuffle.partitions = n` | `get_spark` enforces these. They are also passed as job properties and cluster defaults, so they are visible in the Dataproc console. |
| Timing jobs | One job per mode: `--mode pr`, then `--mode ppr` | Rule 12: preparation is timed separately for PR and for PPR (`prep_shared=False`). With `--mode both`, PPR would reuse PR's prepared graph and warm JVM. `--explain` runs outside the timed window, in the callback after iteration 2 has been timed. |
| Ratio ranking | The 6-worker r1 jobs save the ranks (`--save-ranks`), then `src/analysis.py` writes `top20_ratio` | Saving happens after the timed iterations. The ranking does not depend on cluster size, so it runs once. |
| Outputs | `--out gs://BUCKET/results/<N>w`. The driver writes to a temporary folder and copies the files with the Hadoop FS API (`src/remote_io.py`) | The driver's local disk disappears with the cluster. GCS objects cannot be appended to, so each run gets its own `timings.csv`. `dataproc_collect.sh` merges them. |
| Safety nets | `trap` deletes the cluster on exit, on error and on Ctrl-C. Clusters are also created with `--max-idle=30m --max-age=4h` | The `trap` never runs if the laptop sleeps or loses its network. Dataproc's scheduled deletion still does. |
| One cluster at a time | `assert_no_cluster` refuses to create a cluster while any cluster labelled `app=pagerank` exists | Two clusters at once would exceed 32 vCPU. |

### Data flow

```
Zenodo ──(dataproc_fetch.py on the prep cluster: streamed, MD5 checked)──► gs://BUCKET/raw/*.csv.gz
gs://BUCKET/raw ──(prepare_data.py convert: the ONLY read of the .gz, once)──► gs://BUCKET/parquet/{links,titles,stats.json}
gs://BUCKET/parquet/links ──(prepare_data.py sample)──► gs://BUCKET/parquet/links_10pct
gs://BUCKET/parquet ──(main.py on 2/4/6 workers)──► gs://BUCKET/results/<N>w/<label>/ ──(collect)──► results/cloud/<N>w/
```

There are two ways to get the raw `.gz` files into GCS (`DATA_SOURCE` in the env file):

- **`cluster` (recommended):** the first step of `dataproc_prepare.sh` runs
  `scripts/dataproc_fetch.py` as a job on the prep cluster. The master streams the file from
  Zenodo into GCS and checks the MD5 and size against the pinned values. Nothing goes through
  your home connection; the transfer is Zenodo → Google network. Running the script again
  skips a file that is already present.
- **`local`:** `dataproc_setup.sh data` uploads `$DATA_DIR/raw/*.gz`, which
  `scripts/download_data.sh` has already MD5-checked, with `gcloud storage cp`. That command
  checks integrity end to end, and the script then compares the object size with Zenodo's.
  At 20 Mbit/s upstream, 2.4 GB takes about 16 minutes. Use this if Zenodo is slow or
  unreachable from GCP.

The 10 % sample does not depend on the Parquet layout or the core count. So
`results/cloud/prep/stats_links_10pct.json` must match the local
`/data/parquet/stats_links_10pct.json`: 16,338,379 edges, N = 6,172,735, seed 42. This is a
cheap check that the cloud conversion is identical to the local one.

## 2. One-time setup on Windows

1. **Install the Google Cloud CLI.** Run `winget install Google.CloudSDK`, or use the
   installer from <https://cloud.google.com/sdk/docs/install>. Then open a **new** Git Bash and
   check:
   ```bash
   gcloud --version
   type gcloud      # should be .../google-cloud-sdk/bin/gcloud (the sh wrapper), not gcloud.cmd
   ```
   In Git Bash, the `gcloud` sh wrapper may pick MSYS2's `python3` and crash with
   `LayoutException: ... lib/surface does not exist`. The scripts avoid this: when they find
   the SDK under `%LOCALAPPDATA%` or Program Files, they call its bundled Python directly
   (`setup_gcloud_windows` in `scripts/dataproc_common.sh`). For interactive use, export
   `CLOUDSDK_PYTHON=".../google-cloud-sdk/platform/bundledpython/python.exe"` or use PowerShell.
   Record every real run in [`cloud_runs.md`](cloud_runs.md).

   The scripts run in Git Bash. They set `MSYS_NO_PATHCONV=1` and convert local paths to the
   `D:/...` form for gcloud. If `type gcloud` only finds `gcloud.cmd`, cmd.exe may mangle
   arguments that contain `( ) , ^ *`. In that case, run the scripts from Cloud Shell or WSL
   instead: clone the repo there and use the same commands.
2. **Log in and choose the project:**
   ```bash
   gcloud auth login
   gcloud projects list                      # find PROJECT_ID
   gcloud config set project PROJECT_ID      # optional; the scripts always pass --project
   ```
   No `gcloud auth application-default login` is needed: the jobs run under the cluster's
   service account.
3. **Billing:** link the project to the billing account that holds the course credits
   (Console → Billing). A **Free Trial** account caps the number of vCPUs running at the same
   time (8 when this was written) **(verify)**. That is too low for 28 vCPU. Upgrade to a paid
   account (the remaining credits still apply) or use the education-credits billing account.
   Add a **budget alert**: Console → Billing → Budgets & alerts, for example at 50 % and 90 % of
   the credits.
4. **Settings file:**
   ```bash
   cp scripts/dataproc_env.sh.example scripts/dataproc_env.sh   # gitignored
   # edit PROJECT_ID, BUCKET (globally unique), REGION/ZONE
   ```
5. **Review the commands without running them:**
   ```bash
   DRY_RUN=1 bash scripts/dataproc_setup.sh
   DRY_RUN=1 bash scripts/dataproc_all.sh
   ```
6. **Setup** enables the APIs, creates the bucket and `spark-events/`, grants IAM, checks
   quotas, uploads the data in `local` mode, and ships the code. It creates no VM:
   ```bash
   bash scripts/dataproc_setup.sh            # or step by step: apis bucket iam quota data code
   ```
   - `iam` grants `roles/dataproc.worker` and bucket `storage.objectAdmin` to the default
     Compute Engine service account (`PROJECT_NUMBER-compute@developer.gserviceaccount.com`).
     Newer organisations no longer give that account Editor automatically. If your account is
     not allowed to change IAM, ask the project owner to run this step.
   - Clusters use the `default` VPC network. It must exist and must keep its
     `default-allow-internal` firewall rule. Image 2.2 gives VMs internal IPs only, so only the prep cluster is created with `--public-ip-address` (the Zenodo fetch needs the internet; the first attempt failed with "Network is unreachable").

### Quotas

`dataproc_setup.sh quota` prints the regional and global quotas, then checks the ones the
6-worker cluster needs:

| Quota | Scope | Needed |
|---|---|---|
| `CPUS` | region | 28 |
| `N2_CPUS` (N2 machine family) | region | 28 |
| `CPUS_ALL_REGIONS` | global | 28 |
| `INSTANCES`, `IN_USE_ADDRESSES` | region | 7 |
| `SSD_TOTAL_GB` (pd-balanced counts as SSD) | region | 448 |

New projects often start below these values **(verify)**. To raise a quota, go to Console →
IAM & Admin → Quotas & system limits, filter on the metric and the region, and use "Edit
quotas". Ask for 32 CPUs, which is the assignment cap, so the cluster can never exceed it.
Increases are usually approved within minutes to a few hours. Do this **before** the day of
the run. Alternatives if a quota stays too low: smaller disks (`WORKER_BOOT_DISK_GB=50`, the
same for every config), or `pd-standard` disks, which count against `DISKS_TOTAL_GB` instead.

## 3. Running

Each config creates its cluster, runs its jobs and deletes the cluster:

```bash
bash scripts/dataproc_prepare.sh      # once: fetch + convert + 10% sample (prep cluster, 2 workers)
bash scripts/dataproc_run.sh 2        # 2 workers
bash scripts/dataproc_run.sh 4
bash scripts/dataproc_run.sh 6        # also saves ranks and writes the PPR/PR ratio ranking
# or all of the above, sequentially:
bash scripts/dataproc_all.sh
```

For each config, `dataproc_run.sh <N>` does the following:

1. It uploads the **committed** `HEAD` (`git archive` of `src/` → `src.zip`, plus the entry
   scripts) to `gs://BUCKET/code/<sha>/`. Uncommitted changes are **not** shipped; the script
   warns if there are any.
2. It creates `pagerank-<N>w`.
3. It runs the 10 % sanity job, `--mode both --explain`, with label `<N>w_10pct`. Rule 9: the
   10 % data runs first. `--explain` asserts that iteration 2 has exactly one
   `Exchange hashpartitioning(dst, n)` **on Dataproc's own Spark version**. The partitioning
   proof was made on Spark 3.5.10 locally, and this job confirms it holds on the cloud version.
   If the job fails, or if the executor layout is wrong, the config is aborted before the full
   runs.
4. It runs the full-data jobs `<N>w_full_pr_r1` and `<N>w_full_ppr_r1`. With `REPEATS=3` it also
   runs `_r2` and `_r3`, to measure variance.
5. For `ANALYSIS_WORKERS` (6), the r1 jobs save the ranks to `gs://BUCKET/ranks/6w/`, and
   `<N>w_full_ratio` writes `top20_ratio.{csv,md}` and `ratio_sensitivity.md`.
6. For `BONUS_2008=1` and `BONUS_WORKERS`, it runs `<N>w_2008_both`. This needs
   `dataproc_prepare.sh fetch2008 convert2008` first.
7. It deletes the cluster and pulls `gs://BUCKET/results/<N>w/` into `results/cloud/<N>w/`.

It writes the following files:

```
results/cloud/
  timings.csv                    merged: one row per (run, mode), prep separate from iter_1..iter_20
  prep/stats.json, stats_links_10pct.json, logs/{fetch,convert,sample}_2018.log
  <N>w/logs/<label>_<UTC>.log    driver output of each job (sum r = 1 log, rule 5)
  <N>w/<label>/timings.csv, iterations_<mode>.csv, plan_iteration_<mode>.txt,
               top20_*.{csv,md}, run_info.json (executors, cores, Spark version, tau...)
```

`results/cloud/` is written only when you run the scripts. Commit it on your own results
branch, without `build/`, ranks or event logs.

Other options are set through environment variables or the env file:

- `SKIP_10PCT=1` and `SKIP_FULL=1` skip those jobs.
- `KEEP_CLUSTER=1` keeps the cluster for Spark UI screenshots. `MAX_IDLE` still deletes it
  later.
- `REPEATS`, `MODES`, `PARTITIONS` (forces n) and `PARTITIONS_PER_CORE` change the runs.
- `DATAPROC_ENV=other_env.sh` uses another settings file.
- `dataproc_collect.sh [N...|prep|events]` pulls the results again at any time.

### Spark UI evidence

- **During a run:** Console → Dataproc → Clusters → `pagerank-<N>w` → *Web Interfaces*
  (Component Gateway) gives the YARN ResourceManager and the Spark History Server. Take
  screenshots of a running full job's *Jobs*, *Stages* and *SQL* tabs (iteration DAG with one
  Exchange) and *Executors* tab (N executors × 4 cores). The full jobs last several minutes,
  which leaves enough time. `KEEP_CLUSTER=1` keeps the cluster after the jobs if you need
  more time.
- **After deletion:** the event logs are kept in `gs://BUCKET/spark-events` (cluster property
  `spark.eventLog.dir`). Pull them and open them in a local history server, with no cloud
  cost:
  ```bash
  bash scripts/dataproc_collect.sh events        # -> build/spark-events/
  MSYS_NO_PATHCONV=1 docker run --rm -p 18080:18080 \
    -v "$(cygpath -m "$PWD/build/spark-events"):/events" \
    -e SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///events" \
    pagerank-spark:3.5 /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
  # http://localhost:18080
  ```
- The plan-level proof (rule 7) is `plan_iteration_<mode>.txt` for every config. The header
  records AQE, auto-broadcast, `shuffle.partitions`, the Spark version and the partitioning of
  `links`, `nodes` and the ranks after the last iteration.

### Troubleshooting

- **Every job fails at SparkContext start with "Log directory ... does not exist":** the
  `spark-events/.keep` placeholder was not accepted as a directory. Remove the
  `spark:spark.eventLog.dir` and `spark:spark.history.fs.logDirectory` lines from
  `cluster_properties` in `scripts/dataproc_common.sh` and use the image defaults. The event
  logs then go to Dataproc's temp bucket.
- **`executors` is one short of N:** YARN counted vcores and the application master took a
  core on one worker. The cluster sets the memory-only `DefaultResourceCalculator` to avoid
  this **(verify)**. Otherwise use `EXECUTOR_CORES=3`, the same in every config.
- **`cores_total` is wrong but `executors` is right:** `cores_total` comes from
  `defaultParallelism`. If the image sets `spark.default.parallelism`, add
  `spark.default.parallelism=<4N>` to `job_properties` or relax that check.
- **The cluster disappears mid-run:** `MAX_AGE` (4 h) was reached. Raise it when `REPEATS>1`.

## 4. How to verify a config

- `run_info.json`: `executors = N`, `cores_total = 4N`, `spark_conf` shows AQE `false` and
  broadcast `-1`, `plans.*.exchanges = 1`, and `max_abs_sum_err < 1e-9`. The script already
  checks executors, cores and exchanges.
- `iterations_<mode>.csv`: 20 rows, with `abs_err` ≤ 1e-9.
- `timings.csv`: `prep_shared = False` for the full jobs, `iters = 20`, and `nodes = N`.
- The 10 % top 20s match the local `results/local_10pct/` ones, up to ties. The full-data top
  20s match the local full run, if one exists.
- `gcloud dataproc clusters list --region=REGION` is **empty** after the run.

## 5. Cost estimate

**Assumptions (verify):**

| Item | Assumed price |
|---|---|
| `n2-standard-4` on demand in europe-west1 | ≈ $0.21/h (≈ $0.19/h in us-central1) |
| Dataproc fee | $0.010 per vCPU-hour, so $0.04/h per 4-vCPU node |
| `pd-balanced` disk | ≈ $0.11 per GB-month, so 100 GB ≈ $0.015/h per node |

That gives **≈ $0.27 per node-hour**, or $0.81/h for the 2-worker cluster, $1.35/h for 4
workers and $1.89/h for 6. Billing is per second **(verify the minimum)**.

The local full-graph run (`results/local_full/`) took about 28 s per iteration on 12 local cores,
which is in line with the estimate below. The run times below were estimated from the local 10 % run (about 6 s per iteration on 4
cores). The full graph has 10× the edges and 2.2× the pages, so a full iteration should take
about 25–40 s on 8 cores. Each config also spends about 5 minutes on cluster creation and
deletion.

| Step | Nodes | Estimated time | Node-hours | Cost |
|---|---|---|---|---|
| Prepare (fetch ~5 min, convert ~15 min, sample ~3 min) | 3 | ~0.5 h | 1.5 | ~$0.40 |
| 2 workers (10 % + PR + PPR) | 3 | ~1.0 h | 3.0 | ~$0.80 |
| 4 workers | 5 | ~0.7 h | 3.5 | ~$0.95 |
| 6 workers (+ ranks + ratio) | 7 | ~0.6 h | 4.2 | ~$1.15 |
| **Total, REPEATS=1** | | | ~12 | **≈ $3.5** |
| Total, REPEATS=3 | | | ~20 | ≈ $5.5 |

GCS storage is about 5 GB (raw 3 GB, Parquet 1.7 GB, ranks, logs). At about $0.02 per
GB-month, that is ≈ $0.10/month. The collected results are a few MB of egress, so negligible.

**Worst case:** a forgotten 6-worker cluster is deleted by `--max-age=4h`, which caps the
overrun at about 4 × $1.89 ≈ $7.50.

## 6. Cleanup checklist

- [ ] `gcloud dataproc clusters list --region=REGION` is empty. Delete any leftover with
      `gcloud dataproc clusters delete NAME --region=REGION`.
- [ ] `gcloud compute instances list` and `gcloud compute disks list` are empty. Dataproc
      deletes its VMs and disks together with the cluster.
- [ ] `results/cloud/` is collected locally (`bash scripts/dataproc_collect.sh`) and
      committed.
- [ ] After the report is final, free the storage:
      `gcloud storage rm -r gs://BUCKET/ranks gs://BUCKET/raw`. Keep `parquet/` only if you
      plan more runs. At the very end, run `gcloud storage rm -r gs://BUCKET` and also delete
      Dataproc's auto-created temp bucket `dataproc-temp-REGION-...`, found with
      `gcloud storage ls`.
- [ ] Check the billing report a day later. Costs show up with a delay.
