#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
source .env
set +a

PSQL=(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -v ON_ERROR_STOP=1)
ORIG=$(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -tAc "SELECT download_count FROM ods.books WHERE book_id = 1342")
ORIG_TS=$(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -tAc "SELECT updated_at FROM ods.books WHERE book_id = 1342")
ORIG_HASH=$(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -tAc "SELECT source_hash FROM ods.books WHERE book_id = 1342")

echo "=== Before incremental update ==="
"${PSQL[@]}" -c "SELECT language, books, downloads FROM mart.language_totals WHERE language = 'en';"
"${PSQL[@]}" -c "SELECT subject, total_downloads FROM mart.subject_language_metrics WHERE subject IN (SELECT subject FROM ods.book_subjects WHERE book_id = 1342) ORDER BY total_downloads DESC LIMIT 5;"

echo "=== Change one ODS row ==="
"${PSQL[@]}" -c "UPDATE ods.books SET download_count = download_count + 1000, source_hash = source_hash || '-demo', updated_at = NOW() WHERE book_id = 1342;"

echo "=== Incremental refresh ==="
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, downloads FROM mart.language_totals WHERE language = 'en';"
"${PSQL[@]}" -c "SELECT subject, total_downloads FROM mart.subject_language_metrics WHERE subject IN (SELECT subject FROM ods.book_subjects WHERE book_id = 1342) ORDER BY total_downloads DESC LIMIT 5;"

echo "=== Repeat on the same input ==="
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, downloads FROM mart.language_totals WHERE language = 'en';"
"${PSQL[@]}" -c "SELECT (SELECT COUNT(*) FROM mart.book_metrics) AS books, (SELECT SUM(download_count) FROM mart.book_metrics) AS downloads;"

echo "=== Restore sample and rebuild full mart ==="
"${PSQL[@]}" -c "UPDATE ods.books SET download_count = $ORIG, source_hash = '$ORIG_HASH', updated_at = '$ORIG_TS' WHERE book_id = 1342;"
./scripts/build_mart.sh >/dev/null
"${PSQL[@]}" -c "SELECT language, books, downloads FROM mart.language_totals WHERE language = 'en';"
