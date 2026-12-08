-- Схемы хранилища HW2.
-- Выполняется при первом старте контейнера warehouse.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS dq;
CREATE SCHEMA IF NOT EXISTS etl;

-- ============================================================
-- RAW: загруженные пакеты источника
-- ============================================================

CREATE TABLE IF NOT EXISTS raw.batches (
    batch_id    INTEGER      PRIMARY KEY,
    batch_ts    TIMESTAMPTZ  NOT NULL,
    source_file TEXT         NOT NULL,
    book_count  INTEGER      NOT NULL CHECK (book_count >= 0),
    loaded_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.gutendex_books (
    batch_id     INTEGER     NOT NULL REFERENCES raw.batches (batch_id),
    book_id      INTEGER     NOT NULL,
    payload      JSONB       NOT NULL,
    payload_hash TEXT        NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, book_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_books_book_id ON raw.gutendex_books (book_id);

-- ============================================================
-- ODS: очищенные и типизированные книги, текущее состояние
-- ============================================================

CREATE TABLE IF NOT EXISTS ods.books (
    book_id        INTEGER      PRIMARY KEY,
    title          TEXT         NOT NULL,
    primary_author TEXT,
    author_count   SMALLINT     NOT NULL DEFAULT 0 CHECK (author_count >= 0),
    birth_year     SMALLINT,
    death_year     SMALLINT,
    language       TEXT,
    subject_count  SMALLINT     NOT NULL DEFAULT 0 CHECK (subject_count >= 0),
    download_count INTEGER      NOT NULL DEFAULT 0 CHECK (download_count >= 0),
    is_copyright   BOOLEAN      NOT NULL DEFAULT FALSE,
    media_type     TEXT,
    has_epub       BOOLEAN      NOT NULL DEFAULT FALSE,
    has_html       BOOLEAN      NOT NULL DEFAULT FALSE,
    source_batch_id INTEGER     NOT NULL REFERENCES raw.batches (batch_id),
    source_hash    TEXT         NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ods_books_language ON ods.books (language);
CREATE INDEX IF NOT EXISTS idx_ods_books_downloads ON ods.books (download_count DESC);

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

-- ============================================================
-- DDS: история изменений книг (SCD2)
-- ============================================================

CREATE TABLE IF NOT EXISTS dds.books_history (
    book_id        INTEGER     NOT NULL,
    version        INTEGER     NOT NULL,
    title          TEXT        NOT NULL,
    primary_author TEXT,
    download_count INTEGER     NOT NULL,
    batch_id       INTEGER     NOT NULL REFERENCES raw.batches (batch_id),
    valid_from     TIMESTAMPTZ NOT NULL,
    valid_to       TIMESTAMPTZ,
    is_current     BOOLEAN     NOT NULL DEFAULT TRUE,
    PRIMARY KEY (book_id, version),
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

-- У книги не может быть больше одной актуальной версии.
CREATE UNIQUE INDEX IF NOT EXISTS uq_books_history_current
    ON dds.books_history (book_id)
    WHERE is_current;

CREATE INDEX IF NOT EXISTS idx_books_history_period
    ON dds.books_history (book_id, valid_from DESC);

-- ============================================================
-- Служебные таблицы
-- ============================================================

CREATE TABLE IF NOT EXISTS etl.load_state (
    pipeline_name TEXT        PRIMARY KEY,
    last_batch_id INTEGER     NOT NULL,
    last_batch_ts TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE etl.load_state
    ADD COLUMN IF NOT EXISTS last_batch_ts TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS dq.check_results (
    id          BIGSERIAL   PRIMARY KEY,
    run_id      TEXT,
    table_name  TEXT        NOT NULL,
    check_name  TEXT        NOT NULL,
    violations  INTEGER     NOT NULL,
    passed      BOOLEAN     NOT NULL,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON SCHEMA raw IS 'Сырые пакеты источника';
COMMENT ON SCHEMA ods IS 'Очищенные и типизированные данные';
COMMENT ON SCHEMA dds IS 'История изменений (SCD2)';
COMMENT ON SCHEMA dq  IS 'Результаты проверок качества';
COMMENT ON SCHEMA etl IS 'Служебное состояние пайплайна';
COMMENT ON TABLE ods.books IS 'Одна строка = одна книга в текущем состоянии';
COMMENT ON TABLE raw.gutendex_books IS 'Все загруженные пакеты, append-only по batch_id';
COMMENT ON TABLE dds.books_history IS 'Версии книги с интервалами действия; одна current-версия';
