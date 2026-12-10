#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
source .env
set +a
PSQL=(docker compose exec -T warehouse psql -U "$DWH_USER" -d "$DWH_DB" -v ON_ERROR_STOP=1)

echo "=== Before new book ==="
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"
"${PSQL[@]}" -c "SELECT COUNT(*) AS demo_subject_rows FROM mart.subject_language_metrics WHERE subject LIKE 'Demo%';"

echo "=== Insert new ODS book with new language and subject ==="
"${PSQL[@]}" -c "
INSERT INTO ods.books (
    book_id, title, primary_author, author_count, birth_year, death_year,
    language, subject_count, download_count, is_copyright, media_type,
    has_epub, has_html, source_batch_id, source_hash, updated_at
) VALUES (
    999999, 'Demo new book', NULL, 0, NULL, NULL,
    'fr', 1, 12345, false, 'Text', true, true, 99, 'demo-new-book', NOW()
);
INSERT INTO ods.book_subjects (book_id, subject) VALUES (999999, 'Demo subject');
"

echo "=== Incremental: new book ==="
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"
"${PSQL[@]}" -c "SELECT subject, language, book_count, total_downloads FROM mart.subject_language_metrics WHERE subject LIKE 'Demo%';"

echo "=== Change language and subject of the demo book ==="
"${PSQL[@]}" -c "
UPDATE ods.books
SET language = 'de', source_hash = 'demo-changed-language', updated_at = NOW()
WHERE book_id = 999999;
DELETE FROM ods.book_subjects WHERE book_id = 999999 AND subject = 'Demo subject';
INSERT INTO ods.book_subjects (book_id, subject) VALUES (999999, 'Demo changed subject');
"

echo "=== Incremental: old group removed, new group added ==="
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"
"${PSQL[@]}" -c "SELECT subject, language, book_count, total_downloads FROM mart.subject_language_metrics WHERE subject LIKE 'Demo%';"

echo "=== Repeat on the same input ==="
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"

echo "=== Delete demo book and run incremental deletion ==="
"${PSQL[@]}" -c "DELETE FROM ods.books WHERE book_id = 999999;"
"${PSQL[@]}" -f /sql/incremental.sql
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"
"${PSQL[@]}" -c "SELECT COUNT(*) AS demo_subject_rows FROM mart.subject_language_metrics WHERE subject LIKE 'Demo%';"

echo "=== Full rebuild restores the original sample ==="
./scripts/build_mart.sh >/dev/null
"${PSQL[@]}" -c "SELECT language, books, author_count, downloads FROM mart.language_totals WHERE language IN ('fr','de') ORDER BY language;"
