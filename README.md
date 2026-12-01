# ДЗ-1. ETL-проект Gutendex → PostgreSQL (raw → mart)

ETL проект. Ноутбук забирает книги из открытого API
[Gutendex](https://gutendex.com/), сохраняет исходный JSON в `raw`, а потом строит из него
витрину `mart` и грузит всё в PostgreSQL в Docker. Повторный запуск не создаёт дубликатов.
Ещё здесь есть retry, логирование, локальный fallback на случай проблем с API и проверки
того, что `raw` и `mart` не разъехались.

![Результат выполнения ноутбука](docs/notebook_output.png)

## 1. Источник данных

| Параметр | Значение |
| :--- | :--- |
| **Название** | Gutendex - JSON API каталога Project Gutenberg |
| **Тип** | Публичный REST API, без ключа |
| **Endpoint** | `GET https://gutendex.com/books/?page={page}` |
| **Документация** | https://gutendex.com/ |
| **Каталог** | **79 827 книг**, 2 495 страниц по 32 книги |
| **Загружаемый срез** | **11 страниц = 352 книги** (самые скачиваемые) |
| **Формат ответа** | `{"count": 79827, "next": "...", "previous": null, "results": [...]}` |

### Чем подошёл Gutendex

Gutendex подошёл потому, что там есть пагинация и вложенные поля: авторы, темы, языки,
форматы. На таких данных видно, как JSON превращается в обычные таблицы. Ключ не нужен,
так что проект запускается без регистрации.

### Почему не весь каталог

Если забирать весь каталог, получится 2 495 запросов. Для домашнего задания это много,
да и Gutendex иногда не отвечает на отдельные страницы. Ноутбук забирает первые 11 страниц, 352 книги.
Этого хватает, чтобы показать пагинацию и повторы. Сколько страниц грузить, можно поменять
в `.env`. По умолчанию API отдаёт книги по убыванию `download_count`, поэтому в срез попадают
самые скачиваемые.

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

## 2. Целевая модель

Данные лежат в двух схемах. В `raw.gutendex_books` сохраняется JSON книги в том виде,
в котором его отдал API. В `mart` уже лежат обычные таблицы: `books`, `book_authors`
и `book_subjects`.

Витрина строится не из списка в памяти, а из `raw`. Сначала ноутбук записывает `raw`,
потом читает `payload` обратно и делает `mart`. Если книга выпала из среза, она удаляется
из обеих схем. Поэтому `raw` и `mart` относятся к одному набору `book_id`.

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
| - | - | **PRIMARY KEY (`book_id`, `author_order`)** |

### `mart.book_subjects`

| Колонка | Тип | Ограничения |
| :--- | :--- | :--- |
| `book_id` | `INTEGER` | FK → `mart.books`, `ON DELETE CASCADE` |
| `subject` | `TEXT` | Тема / предмет |
| - | - | **PRIMARY KEY (`book_id`, `subject`)** |

Индексы: `mart.books(download_count DESC)`, `mart.books(language)`, `mart.books(is_copyright)`.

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
    EXT -->|list of dicts| RAW
    RAW -->|SELECT payload| TRN
    TRN -->|COPY в staging + upsert| MART
    RAW -->|сверка| CHECK
    MART --> CHECK
```

То же самое текстом:

```
Gutendex API ──(11 страниц JSON)──► Extract ──► Load raw ──► Transform ──► Load mart ──► Verify
   REST, без ключа                  requests     COPY+upsert   читает raw    COPY+upsert   6 проверок
                                   tenacity       raw JSON      pandas         mart       raw ↔ mart
```

Сначала данные попадают в `raw`, и только потом из него собирается `mart`. В конце ноутбук
сверяет оба слоя.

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
```

## 5. Как запустить

Для запуска нужны Git, Docker Desktop и Python 3.9–3.11.

### Шаг 1. Клонировать репозиторий

```bash
git clone https://github.com/<ваш-username>/hw-1.git
cd hw-1
```

### Шаг 2. Создать `.env`

```bash
cp .env.example .env
```

Пароль можно поменять в `.env`. Этот файл не попадает в git. Postgres слушает
**localhost:5434**, чтобы не мешать локальному Postgres. Если порт занят, поменяйте
`POSTGRES_PORT` в `.env`.

### Шаг 3. Поднять PostgreSQL

```bash
docker compose up -d
docker compose ps
```

Дождитесь статуса `healthy`. При первом старте `init/init.sql` создаст схемы `raw` и `mart`
и все четыре таблицы.

### Шаг 4. Установить зависимости

```bash
python3 -m venv .venv
source .venv/bin/activate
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

## 6. Результат выполнения

Скриншот последней ячейки лежит в начале README и в файле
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

Ноутбук запускался два раза. Второй запуск дал те же 352 книги, 346 авторов и 1 285 тем.
Все шесть проверок показали 0, то есть `raw` и `mart` не разъехались.

### Почему `raw` и `mart` не расходятся

`raw` и `mart.books` чистятся от книг вне текущего среза, поэтому наборы `book_id` совпадают.
Витрина строится из `SELECT payload FROM raw.gutendex_books`, а не из памяти. В конце ноутбук
сравнивает количество строк, поля книг, имена и годы авторов, темы. Если что-то не сходится,
он падает с `RuntimeError`.

## 7. Как устроен пайплайн

- **Extract.** Ноутбук проходит страницы 1-11. `tenacity` делает до пяти попыток, если API отвечает
  `429`/`5xx` или рвётся соединение. Если страница не открылась совсем, используется её копия
  из `fixtures/gutendex`, в лог пишется предупреждение.
- **Load raw.** JSON записывается в `raw.gutendex_books` через `COPY` во временную таблицу и upsert.
  Книги, которых нет в новой порции, удаляются, чтобы `raw` оставался снимком текущего запуска.
- **Transform.** Из `raw` читается `payload`, после чего собираются `books`, `authors`, `subjects`.
  `pandas` разворачивает массивы, считает счётчики, приводит годы к `smallint`, убирает дубликаты
  и строки без `title`.
- **Load mart.** `mart.books` записывается через `COPY` и upsert. Книги вне среза удаляются,
  авторы и темы для загруженных книг перезаписываются. Каждый слой загружается в своей транзакции, поэтому
  если Load mart упадёт, `raw` останется новым, а повторный запуск всё выровняет.
- **Verify.** Проверяются шесть вещей: набор `book_id`, поля книги, количество и значения
  авторов, количество и значения тем. Если есть расхождения, ноутбук падает с `RuntimeError`.
- **Ошибки и логи.** Подключения к API и Postgres обёрнуты в `try/except`. Ошибки пишутся
  в `logs/gutendex_etl.log`. Если в `.env` не хватает переменных, ноутбук сразу останавливается.
- **Конфигурация.** Пароли и адреса хранятся только в `.env`, в коде их нет.

## 8. Что можно улучшить

- **Инкрементальная загрузка.** У Gutendex нет `updated_at`, поэтому можно хранить хеш книги
  или забирать только новые `id`.
- **Полный каталог.** Увеличить `GUTENDEX_MAX_PAGES`, добавить очередь запросов и складывать
  сырой JSON в S3/MinIO, чтобы потом переигрывать загрузку.
- **Оркестрация.** Вынести код из ноутбука в модуль и запускать по расписанию через Airflow
  или Prefect.
- **Тесты.** Добавить `pytest` на transform и dbt-тесты на уникальность `book_id`, языки
  и пустые названия.
- **CI.** Настроить GitHub Actions: поднять compose, выполнить ноутбук headless и проверить
  `COUNT(*)`.
- **Миграции.** Перейти на Alembic или Flyway вместо `init.sql`.
- **Наблюдаемость.** Добавить метрики и структурные логи, например в Prometheus/Grafana.
- **Обогащение.** Догружать описания и обложки, сделать отдельные витрины по авторам и темам.
