\echo '=== raw / ODS / SCD2 ==='
SELECT
  (SELECT COUNT(*) FROM raw.batches) AS batches,
  (SELECT COUNT(*) FROM raw.gutendex_books) AS raw_rows,
  (SELECT COUNT(*) FROM ods.books) AS ods_books,
  (SELECT COUNT(*) FROM ods.book_authors) AS ods_authors,
  (SELECT COUNT(*) FROM ods.book_subjects) AS ods_subjects,
  (SELECT COUNT(*) FROM dds.books_history) AS scd2_versions,
  (SELECT COUNT(*) FROM dds.books_history WHERE is_current) AS current_versions;

\echo '=== progress ==='
SELECT * FROM etl.load_state;

\echo '=== ODS by source batch ==='
SELECT source_batch_id, COUNT(*) AS books
FROM ods.books
GROUP BY source_batch_id
ORDER BY source_batch_id;

\echo '=== SCD2 versions by batch ==='
SELECT batch_id,
       COUNT(*) FILTER (WHERE version = 1) AS first_versions,
       COUNT(*) FILTER (WHERE version > 1) AS changed_versions
FROM dds.books_history
GROUP BY batch_id
ORDER BY batch_id;

\echo '=== latest quality checks ==='
SELECT run_id, table_name, check_name, violations, passed
FROM dq.check_results
ORDER BY id DESC
LIMIT 12;

\echo '=== dbt models ==='
SELECT * FROM dds.books_by_language ORDER BY downloads DESC LIMIT 10;
