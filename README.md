# ДЗ2. Airflow: Gutendex, слои и инкремент

## Задача

Применить Airflow к пайплайну из ДЗ1: разложить выполнение на задачи, управлять зависимостями и повторными попытками, спроектировать слои, реализовать перенос данных между ними и обеспечить корректный повторный запуск.

Для запуска взяты две фиксированные партии Gutendex, чтобы результат не зависел от доступности API. Этого хватило, чтобы показать новые книги, обновление существующих, повторный запуск и SCD2.

## Связь с ДЗ1

Предыдущее решение: https://github.com/StacyKarpovets/DE_homeworks/tree/hw1

Что изменилось:

- вместо live API две фиксированные партии;
- добавлен Airflow;
- слои raw/ods/dds вместо raw/mart;
- добавлены SCD2, dbt и проверки качества.

Точка сдачи: ветка hw2, тег hw2-final.

## Входные данные

| Партия | Файл | Страницы Gutendex | Книг | batch_ts |
|---|---|---|---:|---|
| 1 | [sample_data/batch_01.json](sample_data/batch_01.json) | 1-5 | 160 | 2026-11-01 00:00 UTC |
| 2 | [sample_data/batch_02.json](sample_data/batch_02.json) | 1-11 | 352 | 2026-11-15 00:00 UTC |

Партия 2 включает все книги партии 1 плюс книги со страниц 6-11. У трёх книг
(1342, 84, 2701) увеличен download_count на 1000. Так проверяются
вставка новых строк и обновление существующих.

Готовые batch_*.json уже лежат в sample_data. Пересобрать их можно скриптом
[sample_data/make_batches.py](sample_data/make_batches.py), но для этого нужны
снимки fixtures/gutendex/page_01.json ... page_11.json из ветки hw1:
https://github.com/StacyKarpovets/DE_homeworks/tree/hw1/fixtures/gutendex.
Подробности: [sample_data/README.md](sample_data/README.md).

## Слои хранилища

Схемы создаются в [sql/init.sql](sql/init.sql) при первом старте контейнера
warehouse.

### raw: как пришло

Зачем: сохранить каждый полученный пакет источника без изменений.

Таблицы:

- raw.batches: batch_id INTEGER PK, batch_ts TIMESTAMPTZ, source_file TEXT, book_count INTEGER, loaded_at TIMESTAMPTZ.
- raw.gutendex_books: batch_id INTEGER, book_id INTEGER, payload JSONB, payload_hash TEXT, loaded_at TIMESTAMPTZ, PK (batch_id, book_id).

Гранулярность: одна строка на книгу в одном пакете. Пакеты не перезаписывают
друг друга, поэтому после двух партий в raw лежит 160 + 352 = 512 строк.
Обновление: append-only insert; повторный пакет игнорируется.

### ods: очищенные книги

Зачем: очищенные и типизированные книги в текущем состоянии.

Таблица ods.books, одна строка на книгу:

| Поле | Тип | Смысл |
|---|---|---|
| book_id | INTEGER PK | ID книги в Gutendex |
| title | TEXT NOT NULL | Название |
| primary_author | TEXT | Первый автор |
| author_count | SMALLINT NOT NULL | Количество авторов |
| birth_year | SMALLINT | Год рождения первого автора |
| death_year | SMALLINT | Год смерти первого автора |
| language | TEXT | Первый язык |
| subject_count | SMALLINT NOT NULL | Количество тем |
| download_count | INTEGER NOT NULL | Скачивания |
| is_copyright | BOOLEAN NOT NULL | Признак копирайта |
| media_type | TEXT | Тип медиа |
| has_epub | BOOLEAN NOT NULL | Есть EPUB |
| has_html | BOOLEAN NOT NULL | Есть HTML |
| source_batch_id | INTEGER | Пакет, из которого получена текущая строка |
| source_hash | TEXT | Хеш исходного JSON |
| updated_at | TIMESTAMPTZ | Время изменения строки, равно batch_ts |

Дочерние таблицы:

- ods.book_authors: book_id, author_order, author_name, birth_year, death_year, PK (book_id, author_order), FK на ods.books.
- ods.book_subjects: book_id, subject, PK (book_id, subject), FK на ods.books.

Гранулярность: одна строка на книгу, один автор или одна тема. Обновление:
вставка новых книг и upsert изменённых по book_id; дочерние строки
перезаписываются только для изменённых книг.

### dds: история изменений

Зачем: история изменений книг, SCD2.

Таблица dds.books_history:

- book_id INTEGER, version INTEGER, title TEXT, primary_author TEXT, download_count INTEGER, batch_id INTEGER, valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN.
- PK (book_id, version).
- Частичный уникальный индекс (book_id) WHERE is_current разрешает не более одной актуальной версии.
- CHECK (valid_to IS NULL OR valid_to >= valid_from).

Гранулярность: одна строка на версию книги. Границы версий задаются batch_ts:
закрытая версия получает valid_to = batch_ts, новая открывается с
valid_from = batch_ts. Обновление: при изменении title, primary_author
или download_count текущая версия закрывается и создаётся следующая.

### dq и etl

- dq.check_results: результаты проверок, поля run_id, table_name, check_name, violations, passed, checked_at.
- etl.load_state: прогресс пайплайна, поля pipeline_name, last_batch_id, last_batch_ts, updated_at.

## Архитектура и DAG

```mermaid
flowchart LR
    B1["batch_01.json<br/>160 книг"] --> EXT["extract_batch"]
    B2["batch_02.json<br/>352 книги"] --> EXT
    EXT --> RAW["raw.batches<br/>raw.gutendex_books"]
    RAW --> ODS["ods.books<br/>ods.book_authors<br/>ods.book_subjects"]
    ODS --> DQ["quality_checks"]
    ODS --> SCD["dds.books_history<br/>SCD2"]
    ODS --> DBT["dbt: stg_books<br/>books_by_language"]
```

Задачи DAG gutendex_incremental:

1. extract_batch читает партию из sample_data и возвращает метаданные.
2. load_raw_task пишет пакет в raw.
3. transform_ods_task сравнивает хеши и обновляет ods.
4. quality_checks_task выполняет проверки и пишет результаты в dq.
5. scd2_task закрывает старые версии и открывает новые в dds.
6. dbt_build запускает dbt-модели и тесты.

Зависимости: extract_batch -> load_raw_task -> transform_ods_task -> quality_checks_task,
после проверок параллельно идут scd2_task и dbt_build.

## Инкрементальная загрузка

Инкремент реализован в transform_ods_task.

- Ключ: book_id.
- Граница пакета: batch_id и batch_ts; в etl.load_state хранятся last_batch_id и last_batch_ts.
- Партия с batch_id меньше уже применённого отклоняется. Партия с batch_ts меньше last_batch_ts тоже отклоняется как опоздавшая.
- Повтор партии с тем же batch_id и batch_ts разрешён, поэтому повторный запуск остаётся идемпотентным.
- Определение изменений: SHA-256 от канонического JSON книги, поле payload_hash в raw и source_hash в ODS.
- Новые книги вставляются, изменённые обновляются через ON CONFLICT (book_id) DO UPDATE, неизменённые не трогаются.
- Дочерние таблицы перезаписываются только для новых и изменённых книг.
- Raw остаётся append-only: каждый пакет хранится отдельно, повторная загрузка того же пакета не меняет payload и не добавляет строк (ON CONFLICT DO NOTHING по PK batch_id, book_id).

Что получилось на партиях:

| Партия | raw после запуска | ODS после запуска | Новые | Изменённые | Без изменений |
|---|---:|---:|---:|---:|---:|
| 1 | 160 | 160 | 160 | 0 | 0 |
| 2 | 512 | 352 | 192 | 3 | 157 |

Обновления обрабатываются по хешу: у трёх книг изменился download_count,
поэтому они попали в ODS и в SCD2. Опоздавшие строки внутри пакета не важны,
так как выборка идёт по ключу book_id, а не по порядку файла.

Удаления в выбранном сэмпле не встречаются: партия 2 содержит все книги партии 1,
источник ведёт себя как append-only. Для источника с удалениями нужно добавить
soft-delete по отсутствию ключа в новом пакете; в текущей реализации такой
сценарий не заявлен.

Поздний пакет проверен отдельно: пакет с batch_ts меньше last_batch_ts
отклоняется на этапе transform. Он может попасть в raw, но ODS и SCD2 не меняются:
[evidence/09_stale_batch.txt](evidence/09_stale_batch.txt).

## Повторный запуск

Партия 2 запускалась повторно на том же входе.

| Запуск | run_id | raw | ODS | Версии SCD2 | Актуальные версии |
|---|---|---:|---:|---:|---:|
| Партия 1 | manual__2026-12-09T18:38:38+00:00 | 160 | 160 | 160 | 160 |
| Партия 2 | manual__2026-12-09T18:39:03+00:00 | 512 | 352 | 355 | 352 |
| Повтор партии 2 | manual__2026-12-09T18:39:28+00:00 | 512 | 352 | 355 | 352 |

После повтора не появилось ни новых строк raw, ни новых версий SCD2.
Проверка COUNT(*) по группам book_id даёт 0 дублей.
Подтверждения: [evidence/01_batch1.txt](evidence/01_batch1.txt),
[evidence/02_batch2.txt](evidence/02_batch2.txt),
[evidence/03_repeat_batch2.txt](evidence/03_repeat_batch2.txt).

## Проверки качества

Проверки выполняются в quality_checks_task и пишут результаты в dq.check_results.
Если хотя бы одна проверка даёт нарушения, задача падает с AirflowException.

Проверки:

1. author_count_mismatch: author_count совпадает с числом строк в ods.book_authors.
2. subject_count_mismatch: subject_count совпадает с числом строк в ods.book_subjects.
3. birth_year_range: год рождения в диапазоне -3000..2100.
4. death_year_order: год смерти не раньше года рождения.
5. language_format: язык состоит из 2-3 строчных латинских букв.
6. orphan_authors: у авторов есть родительская книга.
7. orphan_subjects: у тем есть родительская книга.
8. raw_batch_completeness: число строк пакета в raw совпадает с book_count из raw.batches.

Успешный запуск: все восемь проверок дали 0, результаты в
[evidence/04_quality_success.txt](evidence/04_quality_success.txt).

Чтобы убедиться, что проверки действительно падают, сделан отдельный DAG quality_demo. Он делает копию ODS в dq.books_bad,
добавляет строку с author_count = 5, birth_year = -5000, death_year = -6000 и language = xx1, после чего запускает
те же базовые проверки. Задача run_checks падает, в dq.check_results остаются
нарушения birth_year_range, death_year_order и language_format, таблица-копия
удаляется. DAG завершается со статусом failed. Подтверждение:
[evidence/05_quality_failure.txt](evidence/05_quality_failure.txt).

## SCD2

Бизнес-ключ: book_id. Отслеживаемые атрибуты: title, primary_author,
download_count. История хранится в dds.books_history.

- При изменении атрибута текущая версия получает valid_to = batch_ts и is_current = false.
- Новая версия получает valid_from = batch_ts, valid_to = NULL, is_current = true, version = max + 1.
- Для книги не может быть больше одной текущей версии, это гарантирует частичный уникальный индекс.
- Интервалы не пересекаются.

Пример книги 1342:

| version | download_count | valid_from | valid_to | is_current |
|---:|---:|---|---|---|
| 1 | 208430 | 2026-11-01 | 2026-11-15 | false |
| 2 | 209430 | 2026-11-15 | NULL | true |

После повтора партии 2 новых версий не появилось: всего 355 версий, из них
352 актуальные. Подтверждение: [evidence/06_scd2.txt](evidence/06_scd2.txt).

## dbt

dbt-проект лежит в [dbt/](dbt/). В DAG его запускает задача dbt_build
командой dbt build.

Модели:

- stg_books (view) читает source('ods', 'books').
- books_by_language (table) агрегирует ref('stg_books') по языкам.

В schema.yml есть тесты unique, not_null для ключа, названия и счётчика
скачиваний. Запуск из DAG: 2 модели, 5 тестов, все PASS. Подтверждение:
[evidence/07_dbt.txt](evidence/07_dbt.txt).

dbt и SCD2 идут параллельно после проверок. dbt читает ODS и не зависит от истории, поэтому падение dbt не откатывает уже закоммиченный SCD2. Для продакшена эти ветки можно связать или запускать dbt после SCD2.

## Запуск

Нужны Docker Desktop и свободные порты 8081 (Airflow) и 5435 (warehouse).

### Настройки

```bash
git clone https://github.com/StacyKarpovets/DE_homeworks.git
cd DE_homeworks
git checkout hw2
cp .env.example .env
```

В .env заменить пароли и сгенерировать ключи:

```bash
openssl rand -base64 32   # AIRFLOW_FERNET_KEY
openssl rand -hex 32      # AIRFLOW_SECRET_KEY
```

Файл .env исключён из git. В .env.example только заглушки.

Если база осталась от предыдущей версии, init.sql на существующем volume не выполнится. Нужен docker compose down -v или отдельная миграция с ALTER TABLE etl.load_state ADD COLUMN last_batch_ts TIMESTAMPTZ.

### Запуск инфраструктуры

```bash
docker compose up -d --build
docker compose ps
```

Airflow UI: http://localhost:8081. Логин admin, пароль из AIRFLOW_ADMIN_PASSWORD
в .env. DAG gutendex_incremental и quality_demo должны появиться в списке.

### Партии

```bash
docker compose exec -T airflow-scheduler \
  airflow dags trigger -c '{"batch_id": 1}' gutendex_incremental

docker compose exec -T airflow-scheduler \
  airflow dags trigger -c '{"batch_id": 2}' gutendex_incremental

# повтор той же партии
docker compose exec -T airflow-scheduler \
  airflow dags trigger -c '{"batch_id": 2}' gutendex_incremental
```

Статус:

```bash
docker compose exec -T airflow-scheduler \
  airflow dags list-runs -d gutendex_incremental
```

Или скриптом:

```bash
./scripts/run_batch.sh 1
./scripts/run_batch.sh 2
./scripts/run_batch.sh 2
```

### Проверка качества с нарушением

```bash
./scripts/run_quality_demo.sh
```

Ожидаемо: run_checks failed, cleanup success, DAG failed. После завершения
dq.books_bad удалена.

### Чтение результатов

```bash
docker compose exec -T warehouse psql -U dwh_user -d dwh \
  -f /opt/airflow/sql/check_results.sql
```

Или отдельные запросы:

```bash
docker compose exec -T warehouse psql -U dwh_user -d dwh -c "
SELECT
  (SELECT COUNT(*) FROM raw.gutendex_books) AS raw_rows,
  (SELECT COUNT(*) FROM ods.books) AS ods_books,
  (SELECT COUNT(*) FROM dds.books_history) AS versions,
  (SELECT COUNT(*) FROM dds.books_history WHERE is_current) AS current_versions;"
```

```bash
docker compose exec -T warehouse psql -U dwh_user -d dwh -c "
SELECT * FROM dds.books_history WHERE book_id = 1342 ORDER BY version;"
```

```bash
docker compose exec -T warehouse psql -U dwh_user -d dwh -c "
SELECT * FROM dds.books_by_language ORDER BY downloads DESC;"
```

### Остановка

```bash
docker compose down       # сохранить volumes
docker compose down -v    # удалить Airflow metadata и warehouse
```

## Evidence

| Файл | Что подтверждает |
|---|---|
| [evidence/00_admin.txt](evidence/00_admin.txt) | Пользователь admin создан из AIRFLOW_ADMIN_USER |
| [evidence/01_batch1.txt](evidence/01_batch1.txt) | Первая партия: 160 книг, задачи success, старт SCD2 |
| [evidence/02_batch2.txt](evidence/02_batch2.txt) | Вторая партия: 192 новые, 3 изменённые, 157 без изменений; SCD2 355/352 |
| [evidence/03_repeat_batch2.txt](evidence/03_repeat_batch2.txt) | Повтор партии 2: те же счётчики, 0 дублей, нет новых версий |
| [evidence/04_quality_success.txt](evidence/04_quality_success.txt) | Восемь проверок качества без нарушений |
| [evidence/05_quality_failure.txt](evidence/05_quality_failure.txt) | Плохая строка: run_checks failed, нарушения в dq.check_results, cleanup |
| [evidence/06_scd2.txt](evidence/06_scd2.txt) | История книги 1342, одна текущая версия, нет пересечений |
| [evidence/07_dbt.txt](evidence/07_dbt.txt) | dbt build: 2 модели, 5 тестов, view и table |
| [evidence/08_dag_structure.txt](evidence/08_dag_structure.txt) | Граф DAG: extract -> load_raw -> transform -> quality, затем SCD2 и dbt |
| [evidence/09_stale_batch.txt](evidence/09_stale_batch.txt) | Пакет с меньшим batch_ts отклонён, данные не изменились |

## Что осталось за рамками

- Удаления не реализованы, потому что выбранный сэмпл append-only. Для источника с удалениями нужен soft-delete или отдельная таблица удалённых ключей.
- Партия выбирается параметром batch_id; автоматическое «следующее пакет» по расписанию не включено.
- dbt-модели простые, витрина не строилась: по заданию DM/mart не требуется.
- Для реального API можно добавить сохранение ответов в S3/MinIO и перейти на ежедневное расписание.
- Для CI можно поднимать compose, запускать DAG через CLI и проверять dq.check_results.

## Структура

```text
DE_homeworks/  (ветка hw2)
├── README.md
├── .env.example
├── .gitignore
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── dags/
│   ├── gutendex_incremental_dag.py
│   └── quality_demo_dag.py
├── src/etl/
│   └── pipeline.py
├── sql/
│   ├── init.sql
│   └── check_results.sql
├── sample_data/
│   ├── batch_01.json
│   ├── batch_02.json
│   ├── make_batches.py
│   └── README.md
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
├── scripts/
│   ├── run_batch.sh
│   └── run_quality_demo.sh
└── evidence/
```
