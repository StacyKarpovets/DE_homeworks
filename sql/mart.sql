-- Полный пересчёт витрин. Запуск идемпотентен: таблицы очищаются
-- и заполняются заново в одной транзакции.

BEGIN;

ALTER TABLE mart.language_totals
    ADD COLUMN IF NOT EXISTS author_count INTEGER NOT NULL DEFAULT 0;

ALTER TABLE mart.book_metrics
    ADD COLUMN IF NOT EXISTS source_hash TEXT;

CREATE TABLE IF NOT EXISTS mart.book_subject_map (
    book_id  INTEGER NOT NULL,
    subject  TEXT    NOT NULL,
    language TEXT    NOT NULL,
    PRIMARY KEY (book_id, subject)
);

CREATE INDEX IF NOT EXISTS idx_book_subject_map_group
    ON mart.book_subject_map (subject, language);

TRUNCATE mart.book_subject_map, mart.subject_language_metrics, mart.language_totals, mart.book_metrics;

INSERT INTO mart.book_metrics (
    book_id, title, primary_author, language, birth_year, death_year,
    author_era, subject_count, download_count, is_copyright,
    has_epub, has_html, source_hash, updated_at
)
SELECT
    b.book_id,
    b.title,
    b.primary_author,
    COALESCE(b.language, 'unknown') AS language,
    b.birth_year,
    b.death_year,
    CASE
        WHEN b.birth_year IS NULL THEN 'unknown'
        WHEN b.birth_year < 1700 THEN 'before 1700'
        WHEN b.birth_year < 1800 THEN '1700-1799'
        WHEN b.birth_year < 1850 THEN '1800-1849'
        WHEN b.birth_year < 1900 THEN '1850-1899'
        ELSE '1900+'
    END AS author_era,
    b.subject_count,
    b.download_count,
    b.is_copyright,
    b.has_epub,
    b.has_html,
    b.source_hash,
    b.updated_at
FROM ods.books b;

INSERT INTO mart.book_subject_map (book_id, subject, language)
SELECT
    s.book_id,
    s.subject,
    COALESCE(b.language, 'unknown') AS language
FROM ods.book_subjects s
JOIN ods.books b USING (book_id);

INSERT INTO mart.subject_language_metrics (
    subject, language, book_count, author_count, total_downloads, avg_downloads
)
SELECT
    s.subject,
    COALESCE(b.language, 'unknown') AS language,
    COUNT(DISTINCT b.book_id) AS book_count,
    COUNT(DISTINCT b.primary_author) AS author_count,
    SUM(b.download_count) AS total_downloads,
    ROUND(AVG(b.download_count)::numeric, 2) AS avg_downloads
FROM ods.book_subjects s
JOIN ods.books b USING (book_id)
GROUP BY s.subject, COALESCE(b.language, 'unknown');

INSERT INTO mart.language_totals (language, books, author_count, downloads, avg_downloads)
SELECT
    language,
    COUNT(*) AS books,
    COUNT(DISTINCT primary_author) AS author_count,
    SUM(download_count) AS downloads,
    ROUND(AVG(download_count)::numeric, 2) AS avg_downloads
FROM mart.book_metrics
GROUP BY language;

INSERT INTO mart.build_state (pipeline_name, last_source_ts, updated_at)
VALUES ('hw3', (SELECT MAX(updated_at) FROM ods.books), NOW())
ON CONFLICT (pipeline_name) DO UPDATE
SET last_source_ts = EXCLUDED.last_source_ts,
    updated_at = NOW();

COMMIT;

ALTER TABLE mart.book_metrics ALTER COLUMN source_hash SET NOT NULL;

ANALYZE mart.book_metrics;
ANALYZE mart.subject_language_metrics;
ANALYZE mart.language_totals;
