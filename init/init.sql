-- Целевая БД для Gutendex ETL.
-- Скрипт выполняется автоматически при первом старте контейнера
-- (пока volume gutendex_pgdata пустой).

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS mart;

-- Сырой слой: исходный JSON книги без изменений.
-- Нужен для replay и разбора спорных случаев без повторного похода в API.
CREATE TABLE IF NOT EXISTS raw.gutendex_books (
    book_id   INTEGER     PRIMARY KEY,
    payload   JSONB       NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Витрина: одна строка = одна книга, поля приведены к удобным типам.
CREATE TABLE IF NOT EXISTS mart.books (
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
    loaded_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Нормализованные авторы: у книги может быть несколько авторов.
CREATE TABLE IF NOT EXISTS mart.book_authors (
    book_id      INTEGER  NOT NULL REFERENCES mart.books (book_id) ON DELETE CASCADE,
    author_order SMALLINT NOT NULL,
    author_name  TEXT     NOT NULL,
    birth_year   SMALLINT,
    death_year   SMALLINT,
    PRIMARY KEY (book_id, author_order)
);

-- Нормализованные темы: у книги может быть много subject-строк.
CREATE TABLE IF NOT EXISTS mart.book_subjects (
    book_id INTEGER NOT NULL REFERENCES mart.books (book_id) ON DELETE CASCADE,
    subject TEXT    NOT NULL,
    PRIMARY KEY (book_id, subject)
);

CREATE INDEX IF NOT EXISTS idx_books_download_count ON mart.books (download_count DESC);
CREATE INDEX IF NOT EXISTS idx_books_language       ON mart.books (language);
CREATE INDEX IF NOT EXISTS idx_books_copyright      ON mart.books (is_copyright);

COMMENT ON SCHEMA raw  IS 'Сырые ответы API (JSONB)';
COMMENT ON SCHEMA mart IS 'Витрина для аналитики';
COMMENT ON TABLE raw.gutendex_books      IS 'Исходный JSON книги из https://gutendex.com/books';
COMMENT ON TABLE mart.books              IS 'Книги: плоские атрибуты и счётчики';
COMMENT ON TABLE mart.book_authors       IS 'Авторы книг (1:N)';
COMMENT ON TABLE mart.book_subjects      IS 'Темы/предметы книг (1:N)';
COMMENT ON COLUMN mart.books.primary_author IS 'Первый автор из массива authors';
COMMENT ON COLUMN mart.books.has_epub       IS 'В formats есть application/epub+zip';
COMMENT ON COLUMN mart.books.has_html       IS 'В formats есть text/html';
