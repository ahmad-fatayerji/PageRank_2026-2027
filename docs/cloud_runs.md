# Cloud run log: 2 / 4 / 6 workers on GCP Dataproc

This is the record of the actual Dataproc runs. The runbook (how to run) is
[`cloud.md`](cloud.md); the final timing table goes in README §5.1. Fill in one section per
config right after its run, from `results/cloud/<N>w/`.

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

- Date (UTC):
- Commit (code sha in `gs://BUCKET/code/<sha>/`):
- Hardware (`results/cloud/prep/specs_*.md`): 3 × n2-standard-4, Intel Ice Lake, 64 GB pd-balanced
- First attempt stopped during the fetch: its VMs landed on Intel Cascade Lake, before the CPU platform was pinned
- Command: `bash scripts/dataproc_prepare.sh`
- Wall time (cluster create → delete):
- `results/cloud/prep/stats.json`: N = , links =
- 10 % sample matches local (16,338,379 edges, N = 6,172,735): yes / no
- Notes:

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

_Not run yet._

## 4 workers

_Not run yet._

## 6 workers

_Not run yet._

## Spending

| Step | Date | Cost (USD) | Running total |
|---|---|---:|---:|
| | | | |

Budget: $50 of credits. Stop and review if the running total passes $10.
