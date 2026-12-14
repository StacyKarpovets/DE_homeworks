# ДЗ3. Витрина и дашборд по каталогу Gutendex

## Задача

Довести ODS из ДЗ2 до аналитического результата: построить витрину, проверить её и собрать дашборд. Ниже описание того, что получилось, как это запускается и где лежат подтверждения.

## Связь с ДЗ2

Предыдущее решение: https://github.com/StacyKarpovets/DE_homeworks/tree/hw2

Extract и Load повторно не запускаются. В HW3 используется сохранённая выборка ODS из HW2: 352 книги, 346 связей книга-автор (243 уникальных имени автора), 1285 связей книга-тема. Файлы выборки лежат в sample_data, поэтому результат воспроизводится без Airflow и без внешнего API.

Что изменилось:

- добавлена аналитическая витрина mart;
- добавлен дашборд Grafana;
- добавлены автоматические проверки витрины;
- добавлены инкрементальное обновление и оптимизация через предварительную агрегацию.

Точка сдачи: ветка hw3 и тег hw3-final.

## Потребитель и вопросы

Потребитель: редактор каталога Project Gutenberg, который решает, какие языки и темы продвигать.

Витрина отвечает на вопросы:

1. Какие языки дают основной объём скачиваний и сколько в них книг?
2. Какие темы самые популярные по числу книг и скачиваний?
3. Книги авторов каких эпох чаще скачивают?

## Данные и гранулярность

Источник витрины: ODS из HW2.

| Таблица | Гранулярность | Ключ | Назначение |
|---|---|---|---|
| ods.books | одна строка на книгу | book_id | текущее состояние книги |
| ods.book_authors | одна строка на автора книги | book_id, author_order | авторы |
| ods.book_subjects | одна строка на тему книги | book_id, subject | темы |

Витрина состоит из четырёх объектов.

mart.book_metrics: одна строка на книгу, ключ book_id. Измерения: language, author_era, birth_year, death_year, is_copyright, has_epub, has_html. Показатели: download_count, subject_count. Используется для KPI, разреза по эпохам и списка книг.

mart.subject_language_metrics: одна строка на пару subject + language. Показатели: book_count, author_count, total_downloads, avg_downloads. Сумма скачиваний по темам не аддитивна между темами: одна книга может входить в несколько тем. Это указано в описании панели.

mart.language_totals: одна строка на язык. Показатели: books, author_count, downloads, avg_downloads. Предварительная агрегация для дашборда.

mart.book_subject_map: служебная bridge-таблица, одна строка на пару book_id + subject с текущим language. Нужна для инкремента: по ней находятся старые группы subject+language, которые надо пересчитать после смены языка или набора тем.

Физическое представление: таблицы PostgreSQL. Основная заливка в sql/mart.sql идёт в одной транзакции, после COMMIT отдельно ставятся NOT NULL и ANALYZE. Повторный запуск очищает и заново заполняет таблицы, поэтому строки и показатели не накапливаются.

## Схема пути данных

```mermaid
flowchart LR
    HW2["ODS из HW2"] --> CSV["sample_data<br/>CSV-выборка"]
    CSV --> ODS["ods.books<br/>ods.book_authors<br/>ods.book_subjects"]
    ODS --> BOOK["mart.book_metrics"]
    ODS --> MAP["mart.book_subject_map"]
    MAP --> SUBJ["mart.subject_language_metrics"]
    BOOK --> LANG["mart.language_totals"]
    BOOK --> GRAF["Grafana"]
    SUBJ --> GRAF
    LANG --> GRAF
```

## Показатели и правила расчёта

- books: количество строк в mart.book_metrics, то есть количество книг.
- downloads: сумма download_count по книгам.
- avg_downloads: downloads / books, среднее именно по книгам, а не среднее средних.
- book_count в парах subject + language: count(distinct book_id) по теме и языку.
- author_count в парах subject + language: count(distinct primary_author) по теме и языку.
- author_era: эпоха по году рождения первого автора: before 1700, 1700-1799, 1800-1849, 1850-1899, 1900+, unknown при отсутствии года.
- language: первый язык книги, unknown при отсутствии языка.

Фильтр дашборда: language. Значение All означает все языки, выбор конкретного языка меняет все карточки.

В витрину включаются все 352 книги ODS без исключений. NULL language нормализуется в unknown, birth_year остаётся NULL, а author_era для такого автора становится unknown. Книги без автора сохраняются с NULL в primary_author.

Выбраны таблицы, а не view: витрина пересчитывается полным refresh, BI делает повторяющиеся агрегаты, а language_totals заранее сворачивает 352 книги в 9 строк. View пересчитывал бы соединения и агрегации на каждый запрос дашборда.

## Дашборд

Grafana подключена к PostgreSQL и читает витрину.

Карточки:

1. KPI: книг в выборке, скачиваний, среднее число скачиваний на книгу.
2. Скачивания по языкам.
3. Скачивания по эпохе автора.
4. Таблица тем по языкам: subject, language, book_count, total_downloads, avg_downloads.

Скриншоты:

- все языки: evidence/dashboard_all.png
- фильтр language = fr: evidence/dashboard_filtered.png

На фильтре fr дашборд показывает 15 книг, 395235 скачиваний и 26.35 тыс. в среднем на книгу. SQL-сверка:

```bash
./scripts/check_bi.sh fr
```

Результат: 15 книг, 395235 скачиваний, 26349.00 в среднем. Evidence: evidence/05_bi_reconciliation.txt.

## Как запустить

Нужны Docker Desktop и свободные порты 5436 для warehouse и 3001 для Grafana.
Если на машине уже есть другой checkout с проектом hw3, задайте COMPOSE_PROJECT_NAME=hw3-2 перед docker compose up. Порты 5436 и 3001 при этом всё равно должны быть свободны: для параллельного запуска нужен отдельный override портов или остановка первого стека.

### Настройки

```bash
cd DE_homeworks
cp .env.example .env
```

В .env заменить пароль DWH_PASSWORD. Файл .env исключён из git.

### Запуск

```bash
docker compose up -d --build
docker compose ps
```

При первом старте warehouse создаёт ODS и загружает CSV. Сервис mart-build один раз выполняет sql/mart.sql. Grafana стартует после успешного построения витрины.

Grafana: http://localhost:3001/d/hw3-gutendex

Логин не нужен, включён анонимный просмотр. Фильтр языка находится в верхней части дашборда.

### Повторное построение

```bash
./scripts/build_mart.sh
./scripts/run_checks.sh
```

### Если база уже была создана раньше

init.sql выполняется только на пустом volume. Для перезагрузки выборки нужен:

```bash
docker compose down -v
docker compose up -d --build
```

## Проверки

scripts/run_checks.sh запускает sql/checks.sql с ON_ERROR_STOP=1. Проверки:

1. book_count: число книг в mart.book_metrics совпадает с ODS.
2. book_key_unique_not_null: book_id уникален и не NULL в витрине.
3. book_required_fields: title, language, download_count, updated_at и source_hash заполнены.
4. book_key_sets_match: множества book_id в ODS и витрине совпадают, проверка через EXCEPT с двух сторон.
5. book_rows_match: построчная сверка book_metrics с ODS по полям книги, через EXCEPT с двух сторон.
6. book_subject_map_match: bridge-таблица совпадает с ODS по book_id, subject и language.
7. subject_count_match: subject_count в mart.book_metrics совпадает с числом строк в ods.book_subjects.
8. downloads_total: сумма скачиваний в витрине совпадает с ODS.
9. language_totals_match: books, author_count и downloads в language_totals совпадают с агрегацией book_metrics.
10. language_totals_avg: avg_downloads в language_totals равен downloads / books.
11. subject_metrics_match: book_count, author_count и total_downloads по темам совпадают с ODS.
12. subject_avg_calc: avg_downloads равен total_downloads / book_count.

Успешный запуск: evidence/02_checks.txt.

Повторный полный пересчёт два раза подряд даёт те же значения: 352 книги, 791 группа subject+language, 9 языков, 9 961 847 скачиваний. Evidence: evidence/04_repeat_rebuild.txt.

## Дополнительно: инкрементальное обновление

sql/incremental.sql сравнивает source_hash книг в ODS и mart.book_metrics. Поэтому в changed_books попадают только новые и реально изменённые книги, а не все строки с одинаковым updated_at. last_source_ts хранится для аудита. Затрагиваемые пары subject+language и языковые итоги пересчитываются заново.

Демонстрация:

```bash
./scripts/demo_incremental.sh
```

Скрипт меняет download_count книги 1342 на +1000, запускает инкремент, повторяет его без изменений и восстанавливает исходную выборку.

Результат: downloads для en меняются с 8 826 504 на 8 827 504, затронутые темы увеличиваются на 1000. Повтор не меняет итог. Evidence: evidence/03_incremental.txt.

Инкремент хранит bridge-таблицу mart.book_subject_map. Перед обновлением он фиксирует старые группы subject+language и старые языки, после обновления добавляет новые. Поэтому при смене языка или набора тем пересчитываются и старые, и новые группы. Удалённые из ODS книги определяются как ключи, которых больше нет в ODS, и удаляются из витрины. Изменения ищутся по source_hash, поэтому одинаковый updated_at ничего не ломает, а повторный запуск ничего не меняет.

Отдельное демо с новой книгой, сменой языка и удалением:

```bash
./scripts/demo_new_book.sh
```

Скрипт добавляет книгу 999999 с языком fr и темой Demo subject, затем меняет язык на de и тему на Demo changed subject, повторяет инкремент и удаляет книгу. Проверяются новые группы, исчезновение старых групп и удаление строки без полного пересчёта. В конце выполняется полный rebuild. Evidence: evidence/03b_new_book.txt.

## Дополнительно: оптимизация

Для дашборда язык агрегируется не по 352 книгам при каждом запросе, а читается из mart.language_totals с 9 строками.

На реальной витрине 352 строки разница мала, поэтому методология проверена на синтетической копии x100: 35 200 строк.

- до: Seq Scan 35 200 строк, HashAggregate, 841 buffer, execution 4.649 ms;
- после: Seq Scan 9 строк, 1 buffer, execution 0.016 ms.

Результат одинаковый: 9 языков и одинаковые суммы. Дашборд использует настоящую витрину на 352 строки, копия нужна только для замера. Evidence: evidence/06_optimization.txt.

## Evidence

Дашборд без фильтра: 352 книги, 9 языков, 9 961 847 скачиваний.

![Дашборд без фильтра](evidence/dashboard_all.png)

Дашборд с фильтром language = fr: 15 книг, 395 235 скачиваний, 26 349.00 в среднем на книгу.

![Дашборд с фильтром language = fr](evidence/dashboard_filtered.png)

| Файл | Что подтверждает |
|---|---|
| evidence/00_profile.txt | Профиль ODS: книги, связи авторов и тем |
| evidence/01_mart_rows.txt | Строки витрины, ключи и топ тем |
| evidence/02_checks.txt | Двенадцать автоматических проверок |
| evidence/03_incremental.txt | Инкремент, затронутые группы и повтор |
| evidence/03b_new_book.txt | Новая книга, смена языка и темы, удаление, повтор |
| evidence/04_repeat_rebuild.txt | Два полных пересчёта с одинаковым итогом |
| evidence/05_bi_reconciliation.txt | Сверка KPI дашборда с SQL для language = fr |
| evidence/06_optimization.txt | Планы до и после предварительной агрегации |
| evidence/dashboard_all.png | Дашборд без фильтра |
| evidence/dashboard_filtered.png | Дашборд с фильтром language = fr |

## Заметки по реализации

- Grafana сначала не принимала фильтр: переменная подставлялась с кавычками. Рабочий вариант оказался через ${language:raw} и LIKE.
- В таблице тем не было колонки language, при All строки разных языков сливались.
- Инкремент сначала шёл по updated_at и переобрабатывал 195 книг вместо одной. Переделан на сравнение source_hash.
- При смене языка старые группы subject+language не пересчитывались. Добавлена bridge-таблица.
- На 352 строках оптимизация была в пределах шума, поэтому для замера сделана копия x100.

## Ограничения

- Основная витрина пересчитывается полностью; инкремент реализован отдельным скриптом.
- Инкремент демонстрирует изменение download_count, новую книгу, смену языка и темы, а также удаление демо-книги.
- Удалённые книги определяются по отсутствию ключа в ODS; история удалений отдельно не хранится.
- Изменения определяются по source_hash, поэтому last_source_ts не заставляет переобрабатывать все строки с одинаковым timestamp. last_source_ts хранится как метка последнего обновления.
- Дашборд использует фиксированную выборку ODS из HW2, без live-обновления из Airflow.
- В Grafana один фильтр language; дополнительные фильтры не добавлялись.

## Структура

```text
DE_homeworks/
├── README.md
├── .env.example
├── .gitignore
├── docker-compose.yml
├── sql/
│   ├── init.sql
│   ├── mart.sql
│   ├── checks.sql
│   ├── incremental.sql
│   └── benchmark.sql
├── sample_data/
│   ├── ods_books.csv
│   ├── ods_book_authors.csv
│   └── ods_book_subjects.csv
├── scripts/
│   ├── build_mart.sh
│   ├── run_checks.sh
│   ├── check_bi.sh
│   ├── demo_incremental.sh
│   ├── demo_new_book.sh
│   └── benchmark_optimization.sh
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/postgres.yml
│   │   └── dashboards/dashboards.yml
│   └── dashboards/hw3.json
└── evidence/
```
