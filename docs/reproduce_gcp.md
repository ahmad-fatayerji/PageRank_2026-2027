# Reproducing the 2 / 4 / 6-node runs on your own GCP project

This guide is for a reader who wants to rerun our cloud experiment from scratch. Expect about
15 minutes of setup, then about **2.5 hours** of runs: 38 min of data preparation, then 62, 25 and
27 min for the 2-, 4- and 6-worker clusters. That is about 10 node-hours, roughly **$3** of
credits (our own run, failed attempts included, cost about $3.5).
Design details are in [`cloud.md`](cloud.md); our own run record is in
[`cloud_runs.md`](cloud_runs.md).

## 0. Requirements

- A GCP project with billing enabled, on a **paid or education** billing account. A Free Trial
  account caps running vCPUs at 8, and even the 2-worker cluster needs 12.
- Owner or Editor on the project (the setup grants two IAM roles to the Compute Engine
  default service account).
- Quotas in the chosen region: the setup checks them for you. With the defaults, the
  6-worker cluster needs 28 `CPUS` / `N2_CPUS` / `CPUS_ALL_REGIONS`, 7 `INSTANCES` and
  `IN_USE_ADDRESSES`, and 448 GB `SSD_TOTAL_GB`.

## 1. Open Cloud Shell (recommended)

Use **Cloud Shell** (the `>_` icon at the top right of the Console). gcloud, git and bash are
already installed and logged in, so nothing depends on your laptop. The scripts also work in
Git Bash on Windows and in any Linux or macOS shell with the Google Cloud CLI.

```bash
git clone https://github.com/ahmad-fatayerji/PageRank_2026-2027.git
cd PageRank_2026-2027
```

## 2. Settings

Only the project is needed. Export it once per shell; every script below reads it:

```bash
export PROJECT_ID=your-project-id     # gcloud projects list; the bucket will be <project>-pagerank
export BONUS_2008=1                   # optional: also the 2008 bonus snapshot
```

`BUCKET`, `REGION` and `ZONE` can be overridden the same way (defaults: `<project>-pagerank`,
`europe-west1`, `europe-west1-b`). For a persistent configuration, copy
`scripts/dataproc_env.sh.example` to `scripts/dataproc_env.sh` and edit it instead.

Keep every other value as it is: they define the hardware, and the 2/4/6 configs are only
comparable if it is identical. The scripts check before creating a cluster that the zone
offers the pinned CPU platform (Intel Ice Lake), and stop with the list of available
platforms if it does not.

## 3. One-time setup (no VM, about $0)

```bash
DRY_RUN=1 bash scripts/dataproc_setup.sh   # optional: print the commands first
bash scripts/dataproc_setup.sh             # APIs, bucket, IAM, quota check, code upload
```

If the quota check prints `quota LOW`, request an increase in Console → IAM & Admin → Quotas
(ask for 32 CPUs), or lower the disks for **every** node (`MASTER_BOOT_DISK_GB` and
`WORKER_BOOT_DISK_GB`, same value).

## 4. Run everything

```bash
bash scripts/dataproc_all.sh               # prep, then 2, 4 and 6 workers, one cluster at a time
```

This makes the following steps happen:

1. **Prep cluster** (3 VMs, about 40 min). It streams the `.gz` from Zenodo into your bucket
   (MD5 checked), converts it to Parquet once, and draws the 10 % sample. It is the only
   cluster with external IPs, because image 2.2 VMs have none by default and the download
   needs the internet.
2. **2, 4, 6 workers.** For each size the script:
   - creates the cluster;
   - **checks that every VM is identical** (`n2-standard-4`, Intel Ice Lake, 64 GB pd-balanced)
     and aborts otherwise;
   - runs a 10 % job that proves one Exchange per iteration and Σr = 1;
   - runs full PR and full PPR as separate jobs, so data preparation is timed separately
     from the 20 iterations;
   - **checks the executor count** (N executors × 4 cores) after every job.
3. The 6-worker run also writes the PPR/PR ratio ranking and, with `BONUS_2008=1`, the 2008
   snapshot.
4. **Every cluster is deleted** at the end, on error and on Ctrl-C. Clusters also delete
   themselves after 30 min idle or 4 h in total, so a dropped session cannot leave one
   running.

**In Cloud Shell, run one step at a time.** Cloud Shell ends idle sessions, and a 2.5-hour
command is at risk. If the session ends, the Dataproc job keeps running on the cluster, but the
local script that checks it, deletes the cluster and copies the results stops with it. Safer:

```bash
bash scripts/dataproc_prepare.sh     # ~38 min, once
bash scripts/dataproc_run.sh 2       # ~62 min
bash scripts/dataproc_run.sh 4       # ~25 min
bash scripts/dataproc_run.sh 6       # ~27 min (+ PPR/PR ratio, + 2008 if BONUS_2008=1)
```

**If a session dropped mid-run:**

1. `gcloud dataproc clusters list --region=europe-west1` shows the leftover cluster. It deletes
   itself after 30 min idle, or delete it now with
   `gcloud dataproc clusters delete pagerank-<N>w --region=europe-west1`. The next run refuses to
   start while it exists, because two clusters at once could exceed 32 vCPU.
2. Rerun that size: `bash scripts/dataproc_run.sh <N>`. Results already in the bucket for other
   sizes are kept, and `bash scripts/dataproc_collect.sh` pulls them again at any time.

## 5. What you should get

| Checkpoint | Expected |
|---|---|
| `results/cloud/prep/stats.json` | 163,380,007 links, N = 13,685,337 pages |
| `results/cloud/prep/stats_links_10pct.json` | 16,338,379 links, N = 6,172,735 (seed 42) |
| `results/cloud/<N>w/specs_*.md` | every VM `n2-standard-4`, 4 vCPU, 16 GB, Intel Ice Lake, 64 GB pd-balanced |
| `results/cloud/<N>w/*/run_info.json` | `executors` = N, `cores_total` = 4N, `exchanges` = 1, `max_abs_sum_err` < 1e-9 |
| `results/cloud/timings.csv` | one row per (config, mode): `prep_s`, then `iter_1` … `iter_20` |
| Top 20 PR / PPR / ratio | the same pages as in the README (ties aside) |

Timings vary by a few percent between runs and regions. The relative 2 → 4 → 6 speedups are
the comparable quantity.

## 6. Clean up

```bash
gcloud dataproc clusters list --region=europe-west1   # must be empty
gcloud storage rm -r gs://$PROJECT_ID-pagerank        # when done with the data
gcloud storage ls | grep dataproc-temp                # Dataproc's temp bucket: delete it too
```

## Problems we hit, and how the scripts handle them

| Symptom | Cause | Handled by |
|---|---|---|
| Fetch fails: `Network is unreachable` | Image 2.2 VMs have internal IPs only | The prep cluster gets `--public-ip-address` |
| `executors=1`, `master=local[*]` in `run_info.json` | Spark started in local mode on the master VM | Fixed in `src/config.py` (`resolve_master`, commit `90e6dfb`); the jobs are also submitted with `--master yarn`, and the executor check aborts otherwise |
| Quota check: `SSD_TOTAL_GB` too low | 7 × 100 GB disks > 500 GB default quota | 64 GB disks on every node (448 GB) |
| VMs on different Intel generations | N2 mixes Cascade Lake and Ice Lake | `--*-min-cpu-platform="Intel Ice Lake"` plus a per-VM check |
| Windows: `gcloud crashed (LayoutException)` | Git Bash's MSYS2 python3 is used | The scripts call gcloud's bundled Python |
| Prep cluster creation refused: external IPs not allowed | Organization policy `constraints/compute.vmExternalIpAccess` (common on university projects) | Set `DATA_SOURCE="local"` in the env file. Download the files with `scripts/download_data.sh 2018` (and `2008`), then upload them with `bash scripts/dataproc_setup.sh data`. The prep cluster then needs no internet. |
| Jobs cannot read `gs://…` | Private Google Access off on the `default` subnet | Dataproc normally enables it when it creates the first cluster (it did on our project). Otherwise: `gcloud compute networks subnets update default --region=europe-west1 --enable-private-ip-google-access` |
