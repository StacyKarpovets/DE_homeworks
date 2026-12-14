-- Инкрементальное обновление витрин по source_hash.
-- Предполагается, что полный mart.sql уже выполнялся.
-- source_hash в ODS сравнивается с mart.book_metrics, поэтому в changed_books
-- попадают только новые и изменённые книги, а повторный запуск ничего не меняет.

BEGIN;

CREATE TEMP TABLE changed_books ON COMMIT DROP AS
SELECT
    b.*,
    COALESCE(b.language, 'unknown') AS language_key
FROM ods.books b
LEFT JOIN mart.book_metrics m USING (book_id)
WHERE m.book_id IS NULL
   OR b.source_hash IS DISTINCT FROM m.source_hash;

CREATE TEMP TABLE deleted_books ON COMMIT DROP AS
SELECT m.book_id
FROM mart.book_metrics m
LEFT JOIN ods.books b USING (book_id)
WHERE b.book_id IS NULL;

CREATE TEMP TABLE affected_books ON COMMIT DROP AS
SELECT book_id FROM changed_books
UNION
SELECT book_id FROM deleted_books;

-- Старые группы и языки фиксируются до изменения mart.
CREATE TEMP TABLE affected_groups ON COMMIT DROP AS
SELECT subject, language
FROM mart.book_subject_map
WHERE book_id IN (SELECT book_id FROM affected_books)
UNION
SELECT s.subject, COALESCE(b.language, 'unknown') AS language
FROM ods.book_subjects s
JOIN ods.books b USING (book_id)
WHERE s.book_id IN (SELECT book_id FROM changed_books);

CREATE TEMP TABLE affected_languages ON COMMIT DROP AS
SELECT COALESCE(language, 'unknown') AS language
FROM mart.book_metrics
WHERE book_id IN (SELECT book_id FROM affected_books)
UNION
SELECT language_key FROM changed_books;

INSERT INTO mart.book_metrics (
    book_id, title, primary_author, language, birth_year, death_year,
    author_era, subject_count, download_count, is_copyright,
    has_epub, has_html, source_hash, updated_at
)
SELECT
    c.book_id,
    c.title,
    c.primary_author,
    c.language_key,
    c.birth_year,
    c.death_year,
    CASE
        WHEN c.birth_year IS NULL THEN 'unknown'
        WHEN c.birth_year < 1700 THEN 'before 1700'
        WHEN c.birth_year < 1800 THEN '1700-1799'
        WHEN c.birth_year < 1850 THEN '1800-1849'
        WHEN c.birth_year < 1900 THEN '1850-1899'
        ELSE '1900+'
    END,
    c.subject_count,
    c.download_count,
    c.is_copyright,
    c.has_epub,
    c.has_html,
    c.source_hash,
    c.updated_at
FROM changed_books c
ON CONFLICT (book_id) DO UPDATE SET
    title = EXCLUDED.title,
    primary_author = EXCLUDED.primary_author,
    language = EXCLUDED.language,
    birth_year = EXCLUDED.birth_year,
    death_year = EXCLUDED.death_year,
    author_era = EXCLUDED.author_era,
    subject_count = EXCLUDED.subject_count,
    download_count = EXCLUDED.download_count,
    is_copyright = EXCLUDED.is_copyright,
    has_epub = EXCLUDED.has_epub,
    has_html = EXCLUDED.has_html,
    source_hash = EXCLUDED.source_hash,
    updated_at = EXCLUDED.updated_at;

DELETE FROM mart.book_metrics
WHERE book_id IN (SELECT book_id FROM deleted_books);

DELETE FROM mart.book_subject_map
WHERE book_id IN (SELECT book_id FROM affected_books);

INSERT INTO mart.book_subject_map (book_id, subject, language)
SELECT
    s.book_id,
    s.subject,
    COALESCE(b.language, 'unknown') AS language
FROM ods.book_subjects s
JOIN ods.books b USING (book_id)
WHERE s.book_id IN (SELECT book_id FROM changed_books);

DELETE FROM mart.subject_language_metrics m
USING affected_groups a
WHERE m.subject = a.subject
  AND m.language = a.language;

INSERT INTO mart.subject_language_metrics (
    subject, language, book_count, author_count, total_downloads, avg_downloads
)
SELECT
    a.subject,
    a.language,
    COUNT(DISTINCT b.book_id),
    COUNT(DISTINCT b.primary_author),
    SUM(b.download_count),
    ROUND(AVG(b.download_count)::numeric, 2)
FROM affected_groups a
JOIN ods.book_subjects s
  ON s.subject = a.subject
JOIN ods.books b
  ON b.book_id = s.book_id
 AND COALESCE(b.language, 'unknown') = a.language
GROUP BY a.subject, a.language;

DELETE FROM mart.language_totals l
USING affected_languages a
WHERE l.language = a.language;

INSERT INTO mart.language_totals (language, books, author_count, downloads, avg_downloads)
SELECT
    language,
    COUNT(*),
    COUNT(DISTINCT primary_author),
    SUM(download_count),
    ROUND(AVG(download_count)::numeric, 2)
FROM mart.book_metrics
WHERE COALESCE(language, 'unknown') IN (SELECT language FROM affected_languages)
GROUP BY language;

INSERT INTO mart.build_state (pipeline_name, last_source_ts, updated_at)
VALUES ('hw3', (SELECT MAX(updated_at) FROM ods.books), NOW())
ON CONFLICT (pipeline_name) DO UPDATE
SET last_source_ts = EXCLUDED.last_source_ts,
    updated_at = NOW();

COMMIT;
