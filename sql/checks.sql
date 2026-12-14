-- Автоматические проверки витрины.
-- При нарушении psql завершается с ошибкой (ON_ERROR_STOP=1 обязателен).

SET client_min_messages = notice;

TRUNCATE dq.check_results;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT ABS(
        (SELECT COUNT(*) FROM mart.book_metrics) -
        (SELECT COUNT(*) FROM ods.books)
    ) INTO v;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_count', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book_count mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS book_count';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT
        (SELECT COUNT(*) FROM (
            SELECT book_id FROM mart.book_metrics
            GROUP BY book_id HAVING COUNT(*) > 1
        ) d)
        +
        (SELECT COUNT(*) FROM mart.book_metrics WHERE book_id IS NULL)
    INTO v;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_key_unique_not_null', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book key uniqueness/nullability failed: %', v;
    END IF;
    RAISE NOTICE 'PASS book_key_unique_not_null';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM mart.book_metrics
    WHERE title IS NULL OR btrim(title) = ''
       OR language IS NULL OR btrim(language) = ''
       OR download_count IS NULL
       OR updated_at IS NULL
       OR source_hash IS NULL OR btrim(source_hash) = '';
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_required_fields', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book required fields failed: %', v;
    END IF;
    RAISE NOTICE 'PASS book_required_fields';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM (
        (SELECT book_id FROM ods.books
         EXCEPT
         SELECT book_id FROM mart.book_metrics)
        UNION ALL
        (SELECT book_id FROM mart.book_metrics
         EXCEPT
         SELECT book_id FROM ods.books)
    ) t;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_key_sets_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book key sets differ: %', v;
    END IF;
    RAISE NOTICE 'PASS book_key_sets_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM (
        (SELECT book_id, title, primary_author, COALESCE(language, 'unknown'),
                birth_year, death_year, subject_count, download_count,
                is_copyright, has_epub, has_html, source_hash,
                CASE
                    WHEN birth_year IS NULL THEN 'unknown'
                    WHEN birth_year < 1700 THEN 'before 1700'
                    WHEN birth_year < 1800 THEN '1700-1799'
                    WHEN birth_year < 1850 THEN '1800-1849'
                    WHEN birth_year < 1900 THEN '1850-1899'
                    ELSE '1900+'
                END
         FROM ods.books
         EXCEPT
         SELECT book_id, title, primary_author, language, birth_year, death_year,
                subject_count, download_count, is_copyright, has_epub, has_html,
                source_hash, author_era
         FROM mart.book_metrics)
        UNION ALL
        (SELECT book_id, title, primary_author, language, birth_year, death_year,
                subject_count, download_count, is_copyright, has_epub, has_html,
                source_hash, author_era
         FROM mart.book_metrics
         EXCEPT
         SELECT book_id, title, primary_author, COALESCE(language, 'unknown'),
                birth_year, death_year, subject_count, download_count,
                is_copyright, has_epub, has_html, source_hash,
                CASE
                    WHEN birth_year IS NULL THEN 'unknown'
                    WHEN birth_year < 1700 THEN 'before 1700'
                    WHEN birth_year < 1800 THEN '1700-1799'
                    WHEN birth_year < 1850 THEN '1800-1849'
                    WHEN birth_year < 1900 THEN '1850-1899'
                    ELSE '1900+'
                END
         FROM ods.books)
    ) t;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_rows_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book rows differ: %', v;
    END IF;
    RAISE NOTICE 'PASS book_rows_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM (
        (SELECT book_id, subject, language FROM mart.book_subject_map
         EXCEPT
         SELECT s.book_id, s.subject, COALESCE(b.language, 'unknown')
         FROM ods.book_subjects s JOIN ods.books b USING (book_id))
        UNION ALL
        (SELECT s.book_id, s.subject, COALESCE(b.language, 'unknown')
         FROM ods.book_subjects s JOIN ods.books b USING (book_id)
         EXCEPT
         SELECT book_id, subject, language FROM mart.book_subject_map)
    ) t;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('book_subject_map_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'book subject map mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS book_subject_map_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM mart.book_metrics b
    LEFT JOIN (
        SELECT book_id, COUNT(*) AS c
        FROM ods.book_subjects
        GROUP BY book_id
    ) s USING (book_id)
    WHERE b.subject_count <> COALESCE(s.c, 0);
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('subject_count_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'subject_count mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS subject_count_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT ABS(
        (SELECT SUM(download_count) FROM mart.book_metrics) -
        (SELECT SUM(download_count) FROM ods.books)
    ) INTO v;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('downloads_total', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'downloads total mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS downloads_total';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM mart.language_totals l
    FULL JOIN (
        SELECT
            language,
            COUNT(*) AS books,
            COUNT(DISTINCT primary_author) AS author_count,
            SUM(download_count) AS downloads
        FROM mart.book_metrics
        GROUP BY language
    ) x USING (language)
    WHERE l.books IS DISTINCT FROM x.books
       OR l.author_count IS DISTINCT FROM x.author_count
       OR l.downloads IS DISTINCT FROM x.downloads;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('language_totals_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'language totals mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS language_totals_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM mart.language_totals
    WHERE ABS(avg_downloads - ROUND(downloads::numeric / books, 2)) > 0.01;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('language_totals_avg', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'language avg mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS language_totals_avg';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM (
        SELECT
            s.subject,
            COALESCE(b.language, 'unknown') AS language,
            COUNT(DISTINCT b.book_id) AS books,
            COUNT(DISTINCT b.primary_author) AS authors,
            SUM(b.download_count) AS downloads
        FROM ods.book_subjects s
        JOIN ods.books b USING (book_id)
        GROUP BY s.subject, COALESCE(b.language, 'unknown')
    ) expected
    FULL JOIN mart.subject_language_metrics m USING (subject, language)
    WHERE expected.books IS DISTINCT FROM m.book_count
       OR expected.authors IS DISTINCT FROM m.author_count
       OR expected.downloads IS DISTINCT FROM m.total_downloads;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('subject_metrics_match', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'subject metrics mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS subject_metrics_match';
END $$;

DO $$
DECLARE
    v BIGINT;
BEGIN
    SELECT COUNT(*) INTO v
    FROM mart.subject_language_metrics
    WHERE ABS(avg_downloads - ROUND(total_downloads::numeric / book_count, 2)) > 0.01;
    INSERT INTO dq.check_results (check_name, violations, passed)
    VALUES ('subject_avg_calc', v, v = 0);
    IF v <> 0 THEN
        RAISE EXCEPTION 'subject avg mismatch: %', v;
    END IF;
    RAISE NOTICE 'PASS subject_avg_calc';
END $$;

SELECT
    (SELECT COUNT(*) FROM mart.book_metrics) AS books,
    (SELECT SUM(download_count) FROM mart.book_metrics) AS downloads,
    (SELECT ROUND(AVG(download_count)::numeric, 2) FROM mart.book_metrics) AS avg_downloads;
