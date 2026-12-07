-- Схемы и исходные таблицы HW3.
-- ODS-данные взяты из HW2 и лежат в sample_data.

CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS dq;

CREATE TABLE IF NOT EXISTS ods.books (
    book_id        INTEGER      PRIMARY KEY,
    title          TEXT         NOT NULL,
    primary_author TEXT,
    author_count   SMALLINT     NOT NULL CHECK (author_count >= 0),
    birth_year     SMALLINT,
    death_year     SMALLINT,
    language       TEXT,
    subject_count  SMALLINT     NOT NULL CHECK (subject_count >= 0),
    download_count INTEGER      NOT NULL CHECK (download_count >= 0),
    is_copyright   BOOLEAN      NOT NULL,
    media_type     TEXT,
    has_epub       BOOLEAN      NOT NULL,
    has_html       BOOLEAN      NOT NULL,
    source_batch_id INTEGER     NOT NULL,
    source_hash    TEXT         NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS ods.book_authors (
    book_id      INTEGER  NOT NULL REFERENCES ods.books (book_id) ON DELETE CASCADE,
    author_order SMALLINT NOT NULL,
    author_name  TEXT     NOT NULL,
    birth_year   SMALLINT,
    death_year   SMALLINT,
    PRIMARY KEY (book_id, author_order)
);

CREATE TABLE IF NOT EXISTS ods.book_subjects (
    book_id INTEGER NOT NULL REFERENCES ods.books (book_id) ON DELETE CASCADE,
    subject TEXT    NOT NULL,
    PRIMARY KEY (book_id, subject)
);

COPY ods.books (
    book_id, title, primary_author, author_count, birth_year, death_year,
    language, subject_count, download_count, is_copyright, media_type,
    has_epub, has_html, source_batch_id, source_hash, updated_at
) FROM '/sample_data/ods_books.csv' WITH (FORMAT csv, HEADER true);

COPY ods.book_authors (
    book_id, author_order, author_name, birth_year, death_year
) FROM '/sample_data/ods_book_authors.csv' WITH (FORMAT csv, HEADER true);

COPY ods.book_subjects (
    book_id, subject
) FROM '/sample_data/ods_book_subjects.csv' WITH (FORMAT csv, HEADER true);

CREATE TABLE IF NOT EXISTS mart.book_metrics (
    book_id        INTEGER      PRIMARY KEY,
    title          TEXT         NOT NULL,
    primary_author TEXT,
    language       TEXT         NOT NULL,
    birth_year     SMALLINT,
    death_year     SMALLINT,
    author_era     TEXT         NOT NULL,
    subject_count  SMALLINT     NOT NULL,
    download_count INTEGER      NOT NULL,
    is_copyright   BOOLEAN      NOT NULL,
    has_epub       BOOLEAN      NOT NULL,
    has_html       BOOLEAN      NOT NULL,
    source_hash    TEXT         NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.book_subject_map (
    book_id  INTEGER NOT NULL,
    subject  TEXT    NOT NULL,
    language TEXT    NOT NULL,
    PRIMARY KEY (book_id, subject)
);

CREATE INDEX IF NOT EXISTS idx_book_subject_map_group
    ON mart.book_subject_map (subject, language);

CREATE TABLE IF NOT EXISTS mart.subject_language_metrics (
    subject         TEXT    NOT NULL,
    language        TEXT    NOT NULL,
    book_count      INTEGER NOT NULL CHECK (book_count > 0),
    author_count    INTEGER NOT NULL CHECK (author_count >= 0),
    total_downloads BIGINT  NOT NULL CHECK (total_downloads >= 0),
    avg_downloads   NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (subject, language)
);

CREATE TABLE IF NOT EXISTS mart.language_totals (
    language       TEXT    PRIMARY KEY,
    books          INTEGER NOT NULL CHECK (books > 0),
    author_count   INTEGER NOT NULL CHECK (author_count >= 0),
    downloads      BIGINT  NOT NULL CHECK (downloads >= 0),
    avg_downloads  NUMERIC(14, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.build_state (
    pipeline_name  TEXT        PRIMARY KEY,
    last_source_ts TIMESTAMPTZ,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dq.check_results (
    id          BIGSERIAL   PRIMARY KEY,
    check_name  TEXT        NOT NULL,
    violations  INTEGER     NOT NULL,
    passed      BOOLEAN     NOT NULL,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_book_metrics_language
    ON mart.book_metrics (language, download_count DESC);
CREATE INDEX IF NOT EXISTS idx_subject_metrics_language
    ON mart.subject_language_metrics (language, total_downloads DESC);
CREATE INDEX IF NOT EXISTS idx_language_totals_downloads
    ON mart.language_totals (downloads DESC);

COMMENT ON TABLE ods.books IS 'Текущее состояние книг ODS из HW2';
COMMENT ON TABLE mart.book_metrics IS 'Витрина: одна строка на книгу';
COMMENT ON TABLE mart.subject_language_metrics IS 'Витрина: тема + язык, книги и скачивания';
COMMENT ON TABLE mart.language_totals IS 'Предрасчитанные итоги по языкам для дашборда';
