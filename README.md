# ДЗ-1. ELT-пайплайн Gutendex → PostgreSQL (raw → mart)

Первый ELT-проект: Jupyter Notebook постранично забирает книги из публичного REST API
[Gutendex](https://gutendex.com/), сохраняет исходный JSON в `raw`, строит из него плоскую
витрину `mart` и загружает всё в PostgreSQL, поднятый в Docker. Загрузка идемпотентная,
с retry, логированием, fallback на локальный снимок API и шестью проверками консистентности
`raw`/`mart`.

![Результат выполнения ноутбука](docs/notebook_output.png)

---

## 1. Источник данных

| Параметр | Значение |
| :--- | :--- |
| **Название** | Gutendex — JSON API каталога Project Gutenberg |
| **Тип** | Публичный REST API, без ключа |
| **Endpoint** | `GET https://gutendex.com/books/?page={page}` |
| **Документация** | https://gutendex.com/ |
| **Каталог** | **79 827 книг**, 2 495 страниц по 32 книги |
| **Загружаемый срез** | **11 страниц = 352 книги** (самые скачиваемые) |
| **Формат ответа** | `{"count": 79827, "next": "...", "previous": null, "results": [...]}` |

### Почему Gutendex

Это настоящий внешний API с пагинацией и богатыми вложенными объектами: авторы, темы, языки,
форматы файлов. На таких данных хорошо видно все стадии пайплайна — обход страниц, разворачивание
массивов, нормализацию связей и загрузку в несколько таблиц. Ключ не нужен, поэтому проект
воспроизводится одной командой.

### Почему 11 страниц, а не весь каталог

Полный обход — 2 495 запросов; для домашнего задания это избыточно, а Gutendex периодически
зависает на отдельных страницах. Ноутбук забирает верхние 11 страниц (352 книги) — этого достаточно,
чтобы показать пагинацию, retry и идемпотентность. Количество страниц задаётся в `.env`
(`GUTENDEX_MAX_PAGES`). API по умолчанию отдаёт книги в порядке убывания `download_count`,
поэтому срез стабилен и осмыслен: это самые популярные книги каталога.

### Схема данных источника

| Поле | Тип | Описание | Пример |
| :--- | :--- | :--- | :--- |
| `id` | integer | ID книги в Gutendex | `1342` |
| `title` | string | Название | `"Pride and Prejudice"` |
| `authors` | array[object] | Авторы: `{name, birth_year, death_year}` | `[{"name": "Austen, Jane", "birth_year": 1775, "death_year": 1817}]` |
| `summaries` | array[string] | Краткие описания | `["\"Pride and Prejudice\" by Jane Austen is a novel..."]` |
| `editors` | array[object] | Редакторы | `[]` |
| `translators` | array[object] | Переводчики | `[]` |
| `subjects` | array[string] | Темы / предметы | `["Courtship -- Fiction", "England -- Fiction"]` |
| `bookshelves` | array[string] | Полки Project Gutenberg | `["Best Books Ever Listings", "Category: Novels"]` |
| `languages` | array[string] | Языки (ISO 639-1) | `["en"]` |
| `copyright` | boolean | Есть ли копирайт | `false` |
| `media_type` | string | Тип медиа | `"Text"` |
| `formats` | object | MIME-тип → URL файла | `{"text/html": "https://...", "application/epub+zip": "https://..."}` |
| `download_count` | integer | Сколько раз скачали | `208430` |

### Пример записи из API (сокращён)

```json
{
  "id": 1342,
  "title": "Pride and Prejudice",
  "authors": [
    {
      "name": "Austen, Jane",
      "birth_year": 1775,
      "death_year": 1817
    }
  ],
  "summaries": [
    "\"Pride and Prejudice\" by Jane Austen is a novel published in 1813..."
  ],
  "subjects": [
    "Courtship -- Fiction",
    "England -- Fiction",
    "Love stories"
  ],
  "bookshelves": [
    "Best Books Ever Listings",
    "Category: Novels"
  ],
  "languages": ["en"],
  "copyright": false,
  "media_type": "Text",
  "formats": {
    "text/html": "https://www.gutenberg.org/ebooks/1342.html.images",
    "application/epub+zip": "https://www.gutenberg.org/ebooks/1342.epub3.images"
  },
  "download_count": 208430
}
```

---

## 2. Целевая модель

Проект использует два слоя:

- **`raw`** — исходный JSON книги без изменений (JSONB); это снимок текущего запуска;
- **`mart`** — плоская витрина и нормализованные связи, построенные **из `raw`**.

`mart` не собирается из памяти параллельно с `raw`: сначала фиксируем `raw`, затем читаем его
обратно и строим витрину. Оба слоя очищаются от книг, выпавших из текущего среза, поэтому
описывают один и тот же набор `book_id`.

DDL создаётся автоматически при первом старте контейнера из [`init/init.sql`](init/init.sql).

### `raw.gutendex_books`

| Колонка | Тип | Ограничения |
| :--- | :--- | :--- |
| `book_id` | `INTEGER` | **PRIMARY KEY** |
| `payload` | `JSONB` | `NOT NULL`, исходный объект книги |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

### `mart.books`

| Колонка | Тип | Смысл |
| :--- | :--- | :--- |
| `book_id` | `INTEGER` | **PRIMARY KEY** |
| `title` | `TEXT` | `NOT NULL`, название |
| `primary_author` | `TEXT` | Первый автор из массива `authors` |
| `author_count` | `SMALLINT` | `NOT NULL`, сколько авторов |
| `birth_year` | `SMALLINT` | Год рождения первого автора |
| `death_year` | `SMALLINT` | Год смерти первого автора |
| `language` | `TEXT` | Первый язык книги |
| `subject_count` | `SMALLINT` | `NOT NULL`, сколько тем |
| `download_count` | `INTEGER` | `NOT NULL`, скачивания |
| `is_copyright` | `BOOLEAN` | `NOT NULL`, флаг копирайта |
| `media_type` | `TEXT` | `Text` / `Sound` и т.п. |
| `has_epub` | `BOOLEAN` | `NOT NULL`, есть EPUB в `formats` |
| `has_html` | `BOOLEAN` | `NOT NULL`, есть HTML в `formats` |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

### `mart.book_authors`

| Колонка | Тип | Ограничения |
| :--- | :--- | :--- |
| `book_id` | `INTEGER` | FK → `mart.books`, `ON DELETE CASCADE` |
| `author_order` | `SMALLINT` | Порядок автора в массиве |
| `author_name` | `TEXT` | `NOT NULL` |
| `birth_year` | `SMALLINT` | Год рождения |
| `death_year` | `SMALLINT` | Год смерти |
| — | — | **PRIMARY KEY (`book_id`, `author_order`)** |

### `mart.book_subjects`

| Колонка | Тип | Ограничения |
| :--- | :--- | :--- |
| `book_id` | `INTEGER` | FK → `mart.books`, `ON DELETE CASCADE` |
| `subject` | `TEXT` | Тема / предмет |
| — | — | **PRIMARY KEY (`book_id`, `subject`)** |

Индексы: `mart.books(download_count DESC)`, `mart.books(language)`, `mart.books(is_copyright)`.

---

## 3. Архитектура

```mermaid
flowchart LR
    API["Gutendex API<br/>GET /books/?page=N<br/>79 827 книг"]
    EXT["Extract<br/>11 страниц × 32<br/>tenacity retry + cache fallback"]
    RAW["raw.gutendex_books<br/>JSONB · снимок запуска"]
    TRN["Transform<br/>pandas: читает payload из raw"]
    MART["mart.books<br/>mart.book_authors<br/>mart.book_subjects"]
    CHECK["Verify<br/>6 проверок raw / mart"]

    API -->|JSON| EXT
    EXT -->|list[dict]| RAW
    RAW -->|SELECT payload| TRN
    TRN -->|COPY в staging + upsert| MART
    RAW -->|сверка| CHECK
    MART --> CHECK
```

Текстовая схема:

```
Gutendex API ──(11 страниц JSON)──► Extract ──► Load raw ──► Transform ──► Load mart ──► Verify
   REST, без ключа                  requests     COPY+upsert   читает raw    COPY+upsert   6 проверок
                                   tenacity       raw JSON      pandas         mart       raw ↔ mart
```

---

## 4. Структура репозитория

```
hw-1/
├── README.md
├── .gitignore
├── .env.example
├── docker-compose.yml
├── init/
│   └── init.sql
├── notebooks/
│   └── etl.ipynb
├── fixtures/
│   └── gutendex/            # снимки 11 страниц API для fallback
├── docs/
│   └── notebook_output.png  # скриншот результата
├── requirements.txt
└── data/                    # опционально, исключена из git
```

---

## 5. Как запустить

**Нужно:** Git, Docker Desktop (или Docker Engine + Compose v2), Python 3.9–3.11.

### Шаг 1. Клонировать репозиторий

```bash
git clone https://github.com/<ваш-username>/hw-1.git
cd hw-1
```

### Шаг 2. Создать `.env`

```bash
cp .env.example .env
```

При желании поменяйте пароль. Файл `.env` исключён из git.
Postgres слушает **localhost:5434** — порт выбран, чтобы не конфликтовать с локальным Postgres
и другими учебными проектами. Если 5434 занят, поменяйте `POSTGRES_PORT` в `.env`
(ноутбук читает порт оттуда же).

### Шаг 3. Поднять PostgreSQL

```bash
docker compose up -d
docker compose ps
```

Дождитесь статуса `healthy`. При первом старте `init/init.sql` создаёт схемы `raw` и `mart`
и все четыре таблицы.

### Шаг 4. Установить зависимости

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Шаг 5. Запустить ноутбук

Интерактивно:

```bash
jupyter notebook notebooks/etl.ipynb
```

Затем **Run All** (Kernel → Restart & Run All).

Или полностью из терминала:

```bash
jupyter nbconvert --to notebook --execute --inplace notebooks/etl.ipynb
```

Логи пишутся в stdout и в `logs/gutendex_etl.log`.

### Шаг 6. Проверить результат

```bash
docker compose exec postgres psql -U books_etl -d books_dw \
  -c "SELECT COUNT(*) AS books FROM mart.books;"
```

Ожидаемо:

```
 books
-------
   352
(1 row)
```

Полная проверка:

```bash
docker compose exec postgres psql -U books_etl -d books_dw -c "
SELECT
  (SELECT COUNT(*) FROM raw.gutendex_books) AS raw_rows,
  (SELECT COUNT(*) FROM mart.books)         AS books,
  (SELECT COUNT(*) FROM mart.book_authors)  AS authors,
  (SELECT COUNT(*) FROM mart.book_subjects) AS subjects;"
```

Ожидаемо: `352 | 352 | 346 | 1285`.

Топ-5 книг:

```bash
docker compose exec postgres psql -U books_etl -d books_dw -c "
SELECT book_id, title, primary_author, download_count
FROM mart.books
ORDER BY download_count DESC
LIMIT 5;"
```

Быстрая проверка консистентности (должно быть `0`):

```bash
docker compose exec postgres psql -U books_etl -d books_dw -c "
SELECT COUNT(*) AS id_mismatches
FROM raw.gutendex_books r
FULL OUTER JOIN mart.books m USING (book_id)
WHERE r.book_id IS NULL OR m.book_id IS NULL;"
```

### Шаг 7. Остановить

```bash
docker compose down          # данные сохранятся в volume
docker compose down -v       # удалить данные, init.sql выполнится заново
```

---

## 6. Результат выполнения

Скриншот результата — в начале README и в файле
[`docs/notebook_output.png`](docs/notebook_output.png).

Фактический вывод (ноутбук выполнен сверху вниз, без ручных правок):

```text
2026-12-01 07:43:39 | INFO | load_raw: sent=352, raw_total=352
2026-12-01 07:43:39 | INFO | transform: read 352 payloads from raw.gutendex_books
2026-12-01 07:43:39 | INFO | transform: books=352, authors=346, subjects=1285, languages=9, max_downloads=208430
2026-12-01 07:43:39 | INFO | load_mart: {'books': 352, 'authors': 346, 'subjects': 1285}
2026-12-01 07:43:39 | INFO | verify: raw=352, mart=352, mismatches=0
```

```text
### Сводка
   raw_rows  mart_books  authors  subjects  max_downloads
0       352         352      346      1285         208430

### Консистентность raw / mart
       check_name  mismatches
0    book_id sets           0
1     book fields           0
2     author rows           0
3    subject rows           0
4   author values           0
5  subject values           0

### Первые 5 строк (ORDER BY book_id)
   book_id                                              title                 primary_author language  download_count  subject_count  has_epub
0       10                The King James Version of the Bible                           None       en           24756              1      True
1       11                   Alice's Adventures in Wonderland                 Carroll, Lewis       en          121623              4      True
2       12                          Through the Looking-Glass                 Carroll, Lewis       en           15769              4      True
3       16                  Peter Pan : $b [Peter and Wendy]  Barrie, J. M. (James Matthew)       en           25701              5      True
4       23  Narrative of the Life of Frederick Douglass, a...            Douglass, Frederick       en           42092              4      True

### Топ-5 по скачиваниям
   book_id                                    title                primary_author language  download_count  subject_count
0     1342                      Pride and Prejudice                  Austen, Jane       en          208430              7
1       84  Frankenstein; or, The modern Prometheus  Shelley, Mary Wollstonecraft       en          182729              7
2     2701                     Moby Dick; Or, The Whale              Melville, Herman       en          172569              9
3       11             Alice's Adventures in Wonderland                Carroll, Lewis       en          121623              4
4     1661        The Adventures of Sherlock Holmes              Doyle, Arthur Conan       en           96353              3
```

**Идемпотентность и консистентность проверены повторным запуском:** второй прогон дал те же
`352` книги, `346` авторов и `1 285` тем; все шесть проверок `raw`/`mart` — по `0` расхождений.
`raw` и `mart` описывают один и тот же снимок, а не «исторический raw + текущий mart».

### Почему `raw` и `mart` консистентны

- `raw` и `mart.books` очищаются от книг вне текущего среза — множества `book_id` совпадают.
- `mart` строится не из памяти, а из `SELECT payload FROM raw.gutendex_books`.
- В конце ноутбука выполняются 6 проверок; любая ненулевая — `RuntimeError`.
- Проверяются не только счётчики, но и значения: поля книги, имена/годы авторов, темы.

---

## 7. Как устроен пайплайн

- **Extract.** Обход `?page=1..11`; `tenacity` делает до 5 попыток с паузой 0.5 → 8 секунд
  при `ConnectionError`, `Timeout`, `429` и `5xx`. Если страница так и не открылась,
  используется её снимок из `fixtures/gutendex/` — с явным предупреждением в логе.
  Основной путь всегда API; снимок нужен только из-за нестабильности Gutendex.
- **Load raw.** `COPY` в staging + upsert в `raw.gutendex_books`. Книги, которых нет в новой
  порции, удаляются: `raw` — снимок текущего запуска, а не бесконечный архив.
- **Transform.** Читаем `payload` из `raw.gutendex_books` и строим `books`, `authors`, `subjects`.
  `pandas` разворачивает массивы, считает `author_count`, `subject_count`, `has_epub`, `has_html`,
  приводит годы к `smallint`, отбрасывает дубликаты по `id` и строки без `title`.
- **Load mart.** `COPY` в staging + `INSERT ... ON CONFLICT` в `mart.books`; книги вне текущего
  среза удаляются, авторы и темы для загруженных книг перезаписываются. Каждый слой загружается
  в своей транзакции; повторный запуск доводит оба слоя до одного состояния.
- **Verify.** Шесть проверок: совпадение `book_id`, полей книги, количества и значений авторов,
  количества и значений тем. При любом расхождении ноутбук падает с `RuntimeError`.
- **Ошибки и логи.** Подключения к API и Postgres обёрнуты в `try/except`; ошибки попадают
  в `logs/gutendex_etl.log` с контекстом. При отсутствии обязательных переменных в `.env`
  ноутбук останавливается с подсказкой.
- **Конфигурация.** Все креды и параметры — через `python-dotenv`; в коде паролей нет.

---

## 8. Что можно улучшить

- **Инкрементальная загрузка.** У Gutendex нет `updated_at`, но можно хранить хеш книги
  и обновлять только изменившиеся записи или загружать новинки по `id` (watermark).
- **Полный каталог.** Увеличить `GUTENDEX_MAX_PAGES`, добавить очередь/параллельные запросы
  и сохранять сырой JSON в S3/MinIO для replay.
- **Оркестрация.** Вынести код в Python-модуль и запускать по расписанию через Airflow/Prefect.
- **Тесты.** `pytest` на transform, dbt-тесты на уникальность `book_id`, допустимые языки,
  отсутствие пустых названий.
- **CI.** GitHub Actions: поднять compose, выполнить ноутбук headless, проверить `COUNT(*)`.
- **Миграции.** Alembic/Flyway вместо `init.sql`.
- **Наблюдаемость.** Метрики стадий в Prometheus/Grafana, структурные JSON-логи, алерты.
- **Обогащение.** Догружать описания/обложки по `formats`, строить витрину по авторам и темам.
