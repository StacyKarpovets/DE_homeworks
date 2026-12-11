#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
source .env
set +a
PSQL=(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -v ON_ERROR_STOP=1)

echo "=== Build benchmark x100 ==="
"${PSQL[@]}" -f /sql/benchmark.sql >/dev/null
"${PSQL[@]}" -c "SELECT COUNT(*) AS rows FROM benchmark.book_metrics;"

echo "=== Before: aggregate 35 200 rows ==="
"${PSQL[@]}" -c "EXPLAIN (ANALYZE, BUFFERS) SELECT language, COUNT(*) AS books, SUM(download_count) AS downloads FROM benchmark.book_metrics GROUP BY language;"

echo "=== After: read 9 pre-aggregated rows ==="
"${PSQL[@]}" -c "EXPLAIN (ANALYZE, BUFFERS) SELECT language, books, downloads FROM benchmark.language_totals;"

echo "=== Same result ==="
"${PSQL[@]}" -c "SELECT COUNT(*) AS languages, SUM(books) AS books, SUM(downloads) AS downloads FROM benchmark.language_totals;"
