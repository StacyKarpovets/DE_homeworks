#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
source .env
set +a
LANG_CODE="${1:-en}"
docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -v ON_ERROR_STOP=1 -v lang="$LANG_CODE" <<'SQL'
SELECT
  COUNT(*) AS books,
  SUM(download_count) AS downloads,
  ROUND(AVG(download_count)::numeric, 2) AS avg_downloads
FROM mart.book_metrics
WHERE language = :'lang';
SQL
