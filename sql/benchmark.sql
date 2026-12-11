-- Синтетическая копия витрины для проверки эффекта предварительной агрегации
-- на объёме, где разница видна. В дашборде используется настоящая mart.book_metrics.

DROP SCHEMA IF EXISTS benchmark CASCADE;
CREATE SCHEMA benchmark;

CREATE TABLE benchmark.book_metrics AS
SELECT
    m.book_id + g.g * 1000000 AS book_id,
    m.title,
    m.primary_author,
    m.language,
    m.birth_year,
    m.death_year,
    m.author_era,
    m.subject_count,
    m.download_count,
    m.is_copyright,
    m.has_epub,
    m.has_html,
    m.source_hash,
    m.updated_at
FROM mart.book_metrics m
CROSS JOIN generate_series(1, 100) AS g(g);

CREATE TABLE benchmark.language_totals AS
SELECT
    language,
    COUNT(*) AS books,
    COUNT(DISTINCT primary_author) AS author_count,
    SUM(download_count) AS downloads,
    ROUND(AVG(download_count)::numeric, 2) AS avg_downloads
FROM benchmark.book_metrics
GROUP BY language;

ANALYZE benchmark.book_metrics;
ANALYZE benchmark.language_totals;
