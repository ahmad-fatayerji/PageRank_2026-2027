#!/usr/bin/env bash
# Run the whole cloud experiment, one cluster at a time (two at once would exceed 32 vCPU):
#
#   scripts/dataproc_all.sh               prepare (if the Parquet is missing) + 2, 4, 6 workers
#   scripts/dataproc_all.sh 4 6           only these configs (no prepare)
#
# Each config creates and deletes its own cluster (scripts/dataproc_run.sh); a failing config
# stops the sequence. Prerequisite: scripts/dataproc_setup.sh (once). DRY_RUN=1 prints commands.
# shellcheck source=scripts/dataproc_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/dataproc_common.sh"
load_env
require_gcloud

configs=("$@")
if (( ${#configs[@]} == 0 )); then
  read -r -a configs <<<"$WORKER_CONFIGS"
  if is_dry || ! "${GC[@]}" storage ls "$PARQUET_URI/links_10pct/_SUCCESS" >/dev/null 2>&1; then
    log "== prepare (Parquet + 10 % sample in $PARQUET_URI)"
    "$ROOT/scripts/dataproc_prepare.sh"
  else
    log "Parquet already in $PARQUET_URI: skipping prepare"
  fi
fi
for w in "${configs[@]}"; do check_layout "$w"; done

t0=$SECONDS
for w in "${configs[@]}"; do
  log "===== ${w} workers ====="
  "$ROOT/scripts/dataproc_run.sh" "$w"
done
"$ROOT/scripts/dataproc_collect.sh"
log "all configs done (${configs[*]}) in $(( (SECONDS - t0) / 60 )) min; results in results/cloud/"
