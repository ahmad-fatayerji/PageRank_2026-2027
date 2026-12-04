# Thin wrapper over scripts/dev.sh (single source of truth). Run from Git Bash.
#   make up WORKERS=4
#   make submit ARGS="--mode both --input /data/parquet/links_10pct --partitions 16"
#   make test PYTEST_ARGS="-k smoke -v"
#   make up WORKERS=2 SPARK_WORKER_CORES=6 SPARK_WORKER_MEMORY=6g
#   make submit SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g" ARGS="..."
WORKERS ?= 2
ARGS ?=
PYTEST_ARGS ?= -q
DEV := bash scripts/dev.sh

export MSYS_NO_PATHCONV := 1
export WORKERS
# Optional knobs read by scripts/dev.sh / docker-compose.yml (no defaults here: unset keeps theirs).
export SUBMIT_OPTS SPARK_WORKER_CORES SPARK_WORKER_MEMORY

.PHONY: build up down test submit smoke shell logs ps

build:
	$(DEV) build

up:
	$(DEV) up $(WORKERS)

down:
	$(DEV) down

test:
	$(DEV) test $(PYTEST_ARGS)

submit:
	$(DEV) submit $(ARGS)

smoke:
	$(DEV) smoke

shell:
	$(DEV) shell

logs:
	$(DEV) logs

ps:
	$(DEV) ps
