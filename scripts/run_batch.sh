#!/usr/bin/env bash
set -euo pipefail

BATCH_ID="${1:?usage: scripts/run_batch.sh <batch_id>}"

docker compose exec -T airflow-scheduler \
  airflow dags trigger -c "{\"batch_id\": ${BATCH_ID}}" gutendex_incremental
