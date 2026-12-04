#!/usr/bin/env bash
# Local Docker Spark helper. Same subcommands as the Makefile; run from Git Bash (or any bash).
#
#   scripts/dev.sh build                 build image pagerank-spark:3.5
#   scripts/dev.sh up [N]                start master + N workers (default $WORKERS or 2) + client
#   scripts/dev.sh down                  stop and remove containers
#   scripts/dev.sh test [pytest args]    run pytest inside the client container
#   scripts/dev.sh submit [args]         spark-submit $APP (default src/main.py) to spark://spark-master:7077
#   scripts/dev.sh smoke                 submit scripts/cluster_smoke.py to the cluster
#   scripts/dev.sh shell                 bash inside the client container
#   scripts/dev.sh logs [service]        follow logs
#   scripts/dev.sh ps                    list containers
#   scripts/dev.sh datadir               print the resolved shared data dir (DATA_DIR)
#
# Environment knobs (all optional; unset = previous behaviour):
#   WORKERS=N                       default worker count for `up`
#   SPARK_WORKER_CORES=c            cores offered by EACH worker (`up`; compose default 2)
#   SPARK_WORKER_MEMORY=m           memory offered by EACH worker (`up`; compose default 4g)
#   SUBMIT_OPTS="..."               extra spark-submit options for `submit`/`smoke`, inserted
#                                   before the application, e.g.
#                                   SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g --conf k=v"
#                                   (word-split on spaces; values must not contain spaces)
#   MASTER_UI_PORT / DRIVER_UI_PORT host ports of the master / driver UIs
set -euo pipefail

# Git Bash would otherwise rewrite /opt/... and /data/... arguments into Windows paths.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Shared data dir lives outside the repo, next to the MAIN checkout:
#   <parent of main checkout>/PageRank_data   (D:\Codebase\PageRank_data)
# An explicit DATA_DIR always wins. Otherwise the main checkout is found through
# `git rev-parse --git-common-dir` (the same .git for the main checkout and every worktree),
# so the result does not depend on where the worktree lives. A missing directory is a hard
# error: docker would otherwise silently create an empty one and mount it at /data.
resolve_data_dir() {
  if [[ -n "${DATA_DIR:-}" ]]; then
    printf '%s\n' "$DATA_DIR"; return
  fi
  local common main
  common="$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null)" || {
    echo "dev.sh: not a git checkout and DATA_DIR is not set" >&2; return 1; }
  main="$(cd "$common/.." && pwd)"
  printf '%s\n' "$(dirname "$main")/PageRank_data"
}
DATA_DIR="$(resolve_data_dir)"
if [[ ! -d "$DATA_DIR" ]]; then
  echo "dev.sh: DATA_DIR '$DATA_DIR' does not exist; set DATA_DIR to the shared data folder" >&2
  exit 1
fi
DATA_DIR="$(cd "$DATA_DIR" && pwd)"
# Docker on Windows wants D:/... rather than the MSYS /d/... form.
if command -v cygpath >/dev/null 2>&1; then DATA_DIR="$(cygpath -m "$DATA_DIR")"; fi
export DATA_DIR

COMPOSE=(docker compose)   # run from $ROOT (cd above); no -f: MSYS_NO_PATHCONV breaks /d/... paths
MASTER_URL="spark://spark-master:7077"

cmd="${1:-help}"; shift || true
case "$cmd" in
  build)
    "${COMPOSE[@]}" build spark-master "$@" ;;
  up)
    n="${1:-${WORKERS:-2}}"
    "${COMPOSE[@]}" up -d --scale spark-worker="$n"
    echo "Master UI: http://localhost:${MASTER_UI_PORT:-8080}   (DATA_DIR=$DATA_DIR, workers=$n, each ${SPARK_WORKER_CORES:-2} cores / ${SPARK_WORKER_MEMORY:-4g})" ;;
  down)
    "${COMPOSE[@]}" down "$@" ;;
  test)
    # Tests use local[2], so no cluster is needed: reuse the running client if any,
    # otherwise start a throw-away client container (no ports published, no master).
    if [[ -n "$("${COMPOSE[@]}" ps -q --status running spark-client 2>/dev/null)" ]]; then
      "${COMPOSE[@]}" exec -T spark-client python3 -m pytest "${@:--q}"
    else
      "${COMPOSE[@]}" run --rm --no-deps -T spark-client python3 -m pytest "${@:--q}"
    fi ;;
  submit)
    app="${APP:-src/main.py}"
    read -r -a submit_opts <<< "${SUBMIT_OPTS:-}"   # empty/unset -> no extra options
    "${COMPOSE[@]}" exec -T spark-client /opt/spark/bin/spark-submit \
      --master "$MASTER_URL" ${submit_opts[@]+"${submit_opts[@]}"} "$app" "$@" ;;
  smoke)
    APP=scripts/cluster_smoke.py "$0" submit "$@" ;;
  shell)
    "${COMPOSE[@]}" exec spark-client bash ;;
  logs)
    "${COMPOSE[@]}" logs -f "$@" ;;
  ps)
    "${COMPOSE[@]}" ps ;;
  datadir)
    echo "$DATA_DIR" ;;
  *)
    sed -n '2,23p' "$0"; exit 1 ;;
esac
