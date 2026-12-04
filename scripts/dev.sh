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
set -euo pipefail

# Git Bash would otherwise rewrite /opt/... and /data/... arguments into Windows paths.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Shared data dir lives outside the repo. Works from the main checkout
# (../PageRank_data) and from worktrees under ../PageRank_wt/<name> (../../PageRank_data).
if [[ -z "${DATA_DIR:-}" ]]; then
  for cand in ../PageRank_data ../../PageRank_data; do
    if [[ -d "$cand" ]]; then DATA_DIR="$cand"; break; fi
  done
  DATA_DIR="${DATA_DIR:-../PageRank_data}"
fi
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
    echo "Master UI: http://localhost:${MASTER_UI_PORT:-8080}   (DATA_DIR=$DATA_DIR, workers=$n)" ;;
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
    "${COMPOSE[@]}" exec -T spark-client /opt/spark/bin/spark-submit \
      --master "$MASTER_URL" "$app" "$@" ;;
  smoke)
    APP=scripts/cluster_smoke.py "$0" submit "$@" ;;
  shell)
    "${COMPOSE[@]}" exec spark-client bash ;;
  logs)
    "${COMPOSE[@]}" logs -f "$@" ;;
  ps)
    "${COMPOSE[@]}" ps ;;
  *)
    sed -n '2,13p' "$0"; exit 1 ;;
esac
