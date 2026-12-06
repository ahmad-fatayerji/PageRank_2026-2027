# Cloud run log: 2 / 4 / 6 workers on GCP Dataproc

This is the record of the actual Dataproc runs. The runbook (how to run) is
[`cloud.md`](cloud.md); the final timing table goes in README §5.1. Fill in one section per
config right after its run, from `results/cloud/<N>w/`.

**Code version.** Every timed job ran commit `c8a7a82`. Later commits change only how the
Spark master is chosen (`90e6dfb`: `resolve_master`, the root-cause fix for the `local[*]`
attempt below) and the scripts' convenience options (`95c390e`). The algorithm, the plan and
the results are unchanged, so the runs were not repeated.

## Fixed configuration (identical for every config, rule 11)

Do **not** change any of these values between the 2-, 4- and 6-worker runs. Only the number of
workers, and so the executor count and n, changes.

| Setting | Value |
|---|---|
| Region / zone | `europe-west1` / `europe-west1-b` |
| Image | `2.2-debian12` (Spark version recorded in each `run_info.json`) |
| Master | `n2-standard-4` (4 vCPU, 16 GB), 64 GB pd-balanced |
| Each worker | `n2-standard-4` (4 vCPU, 16 GB), 64 GB pd-balanced, primary (no spot/preemptible) |
| CPU platform | `Intel Ice Lake` on every VM, pinned with `--master/worker-min-cpu-platform`; checked by `record_specs` |
| YARN memory per worker | 12288 MB |
| Executors | 1 per worker, 4 cores, 8g heap + 2g overhead, dynamic allocation off |
| Driver | 8g, on the master |
| Partitions n | 3 × executor cores: 24 / 48 / 72 |
| Spark SQL | AQE off, `autoBroadcastJoinThreshold=-1`, `shuffle.partitions = n` |
| Jobs per config | 10 % sanity (`--mode both --explain`), then full PR, then full PPR (separate jobs, prep timed per mode) |
| Safety nets | `--max-idle=30m`, `--max-age=4h`, cluster deleted by the script's trap |

| Workers | Nodes | vCPU incl. master | Executor cores | n |
|---:|---:|---:|---:|---:|
| 2 | 3 | 12 | 8 | 24 |
| 4 | 5 | 20 | 16 | 48 |
| 6 | 7 | 28 | 24 | 72 |

## Data preparation (once)

- Date: 2026-12-06
- Commit: `38767fd` (attempt 3)
- Hardware (`results/cloud/prep/specs_*.md`): 3 × n2-standard-4, Intel Ice Lake, 64 GB pd-balanced
- First attempt stopped during the fetch: its VMs landed on Intel Cascade Lake, before the CPU platform was pinned
- Command: `bash scripts/dataproc_prepare.sh` (through `dataproc_all.sh`, with `BONUS_2008=1`)
- Attempts:
  1. 17:43–17:51 local time (UTC+1): stopped by us. The VMs had landed on Intel Cascade Lake, so we pinned the CPU platform to Ice Lake and restarted.
  2. 17:54–18:35: the fetch failed 3 times with `URLError(OSError(101, 'Network is unreachable'))`. Image 2.2 VMs have internal IPs only, so the cluster could not reach Zenodo. Fix (`38767fd`): the prep cluster only is created with `--public-ip-address`.
  3. 18:35–19:14: **OK**. Fetch 2018 in 182 s (≈ 13 MB/s, MD5 `e40dd380…` OK), convert 21 min, sample 2 min, fetch 2008 in 58 s (MD5 OK), convert 2008 8 min.
- `results/cloud/prep/stats.json`: **N = 13,685,337, links = 163,380,007**, identical to the local conversion.
- 10 % sample: **16,338,379 links, N = 6,172,735**, identical to the local sample (seed 42).
- Note: the prep jobs ran in Spark `local[*]` mode on the master VM (see the 2-worker notes). The output does not depend on the master, and the conversion time is not part of the timing table.
- Private Google Access was enabled on the `default` subnet automatically by the Dataproc service agent when the first cluster was created (Cloud Audit Logs, `subnetworks.setPrivateIpGoogleAccess`), so the internal-IP clusters can reach GCS.

## Config template (copy for each run)

### N workers

- Date (UTC), start → end:
- Commit:
- Command: `bash scripts/dataproc_run.sh N`
- Hardware of every VM (`results/cloud/Nw/specs_*.md`, all identical, checked by the script):
- Checks:
  - [ ] `run_info.json`: executors = N, cores_total = 4N
  - [ ] AQE `false`, broadcast `-1`, `plans.*.exchanges = 1`
  - [ ] `iterations_<mode>.csv`: 20 rows, `abs_err` ≤ 1e-9 (Σr = 1)
  - [ ] 10 % top 20s match `results/local_10pct/`
  - [ ] full top 20s match `results/local_full/`
  - [ ] `gcloud dataproc clusters list` empty afterwards
- Timings (from `results/cloud/timings.csv`):

  | Mode | Preparation (s) | Init (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
  |---|---:|---:|---:|---:|---:|
  | PR | | | | | |
  | PPR | | | | | |

- Spark UI screenshots (`results/cloud/Nw/screenshots/`): SQL tab of one iteration, Executors tab
- Approximate cost (Billing → Reports, filter label `workers=N`):
- Problems and fixes:

## 2 workers

- Date: 2026-12-06, 19:28–20:30 local time (UTC+1), cluster create → delete
- Commit: `c8a7a82` (code shipped to `gs://BUCKET/code/c8a7a82b6647/`)
- Command: `bash scripts/dataproc_run.sh 2` (through `dataproc_all.sh 2 4 6`)
- Hardware: 3 VMs, all `n2-standard-4` (4 vCPU, 16 GB), **Intel Ice Lake**, 64 GB pd-balanced, `europe-west1-b`, image `2.2.90-debian12`. See `results/cloud/2w/specs_*.md` and `cluster_config_*.yaml`.
- Checks:
  - [x] `run_info.json`: master = yarn, executors = 2, cores_total = 8, Spark 3.5.3
  - [x] AQE `false`, broadcast `-1`, `shuffle.partitions = 24`, `plans.*.exchanges = 1`
  - [x] `iterations_<mode>.csv`: 20 rows; max |1 − Σr| = 1.1e-11 (PR), 1.9e-14 (PPR)
  - [x] 10 % top 20s match `results/local_10pct/` (same order)
  - [x] full top 20s match `results/local_full/` (same order)
  - [x] no cluster or VM left afterwards
- Timings (from `results/cloud/timings.csv`, `2w_full_*_r1`):

  | Mode | Preparation (s) | Init (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
  |---|---:|---:|---:|---:|---:|
  | PR | 184.5 | 7.9 | 57.5 | 50.4 / 63.0 | 1150.1 |
  | PPR | 174.3 | 10.8 | 55.6 | 48.8 / 64.1 | 1112.3 |

- Spark event log metrics (full PR job): JVM GC = 18.3 % of executor run time, shuffle read = 16.3 GB, memory and disk spill = 0.
- Problems and fixes: the first attempt (19:14–19:27) ran Spark in **`local[*]` on the master VM**. `run_info.json` showed `master = local[*]`, `executors = 1`, `cores_total = 4`, and the executor check aborted the config before any timed job. Cause: `get_spark` decides whether `spark-submit` already set a master with `SparkConf().contains("spark.master")`, which is always false in Python before the JVM starts. Fix (`c8a7a82`): the jobs are submitted with `--master yarn`. The invalid output was removed from `results/` and from the bucket.

## 4 workers

- Date: 2026-12-06, 20:31–20:54 local time (UTC+1), cluster create → delete
- Commit: `c8a7a82` (code shipped to `gs://BUCKET/code/c8a7a82b6647/`)
- Command: `bash scripts/dataproc_run.sh 4` (through `dataproc_all.sh 2 4 6`)
- Hardware: 5 VMs, all `n2-standard-4` (4 vCPU, 16 GB), **Intel Ice Lake**, 64 GB pd-balanced, `europe-west1-b`, image `2.2.90-debian12`. See `results/cloud/4w/specs_*.md` and `cluster_config_*.yaml`.
- Checks:
  - [x] `run_info.json`: master = yarn, executors = 4, cores_total = 16, Spark 3.5.3
  - [x] AQE `false`, broadcast `-1`, `shuffle.partitions = 48`, `plans.*.exchanges = 1`
  - [x] `iterations_<mode>.csv`: 20 rows; max |1 − Σr| = 5.2e-12 (PR), 1.0e-14 (PPR)
  - [x] 10 % top 20s match `results/local_10pct/` (same order)
  - [x] full top 20s match `results/local_full/` (same order)
  - [x] no cluster or VM left afterwards
- Timings (from `results/cloud/timings.csv`, `4w_full_*_r1`):

  | Mode | Preparation (s) | Init (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
  |---|---:|---:|---:|---:|---:|
  | PR | 62.5 | 1.6 | 18.8 | 17.4 / 21.6 | 376.5 |
  | PPR | 66.1 | 2.3 | 19.8 | 17.8 / 23.3 | 396.9 |

- Spark event log metrics (full PR job): JVM GC = 4.0 % of executor run time, shuffle read = 20.4 GB, memory and disk spill = 0.

## 6 workers

- Date: 2026-12-06, 20:55–21:20 local time (UTC+1), cluster create → delete
- Commit: `c8a7a82` (code shipped to `gs://BUCKET/code/c8a7a82b6647/`)
- Command: `bash scripts/dataproc_run.sh 6` (through `dataproc_all.sh 2 4 6`)
- Hardware: 7 VMs, all `n2-standard-4` (4 vCPU, 16 GB), **Intel Ice Lake**, 64 GB pd-balanced, `europe-west1-b`, image `2.2.90-debian12`. See `results/cloud/6w/specs_*.md` and `cluster_config_*.yaml`.
- Checks:
  - [x] `run_info.json`: master = yarn, executors = 6, cores_total = 24, Spark 3.5.3
  - [x] AQE `false`, broadcast `-1`, `shuffle.partitions = 72`, `plans.*.exchanges = 1`
  - [x] `iterations_<mode>.csv`: 20 rows; max |1 − Σr| = 3.7e-12 (PR), 1.1e-14 (PPR)
  - [x] 10 % top 20s match `results/local_10pct/` (same order)
  - [x] full top 20s match `results/local_full/` (same order)
  - [x] no cluster or VM left afterwards
- Timings (from `results/cloud/timings.csv`, `6w_full_*_r1`):

  | Mode | Preparation (s) | Init (s) | Mean iteration (s) | Min / max iteration (s) | 20 iterations (s) |
  |---|---:|---:|---:|---:|---:|
  | PR | 66.7 | 1.4 | 16.8 | 15.5 / 22.4 | 336.0 |
  | PPR | 75.2 | 1.9 | 18.1 | 15.5 / 23.0 | 361.6 |

- Spark event log metrics (full PR job): JVM GC = 3.5 % of executor run time, shuffle read = 22.9 GB, memory and disk spill = 0.
- Also run on this cluster: `6w_full_ratio` (PPR/PR ranking from the saved ranks, identical to the local one) and `6w_2008_both` (2008 PR and PPR, top 20s identical to `results/bonus_2008/`).

## Spending

Estimate from the cluster lifetimes, at ≈ $0.27 per node-hour (`n2-standard-4` + Dataproc fee + 64 GB disk; see `cloud.md` §5). The Billing report lags by up to a day; check it there for the exact amount.

| Step | Nodes | Minutes | Node-hours | Estimated cost (USD) |
|---|---:|---:|---:|---:|
| Prep, attempt 1 (stopped: Cascade Lake) | 3 | 8 | 0.4 | 0.11 |
| Prep, attempt 2 (no internet) | 3 | 41 | 2.1 | 0.55 |
| Prep, attempt 3 (OK) | 3 | 39 | 2.0 | 0.53 |
| 2 workers, attempt 1 (`local[*]`, aborted) | 3 | 13 | 0.7 | 0.18 |
| 2 workers | 3 | 62 | 3.1 | 0.84 |
| 4 workers | 5 | 23 | 1.9 | 0.52 |
| 6 workers (+ ratio + 2008) | 7 | 25 | 2.9 | 0.79 |
| **Total** | | | **13.1** | **≈ 3.5** |

Plus GCS storage (about 5 GB, ≈ $0.10/month) until the bucket is emptied. Budget: $50 of credits.
