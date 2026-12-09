#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
source .env
set +a
docker compose exec -T warehouse \
  psql -U "$DWH_USER" -d "$DWH_DB" -v ON_ERROR_STOP=1 -f /sql/checks.sql
