#!/usr/bin/env bash
set -euo pipefail

docker compose exec -T airflow-scheduler airflow dags trigger quality_demo
