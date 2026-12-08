# Входные данные

Две фиксированные партии книг Gutendex. Это снимки страниц API, чтобы результат
не зависел от доступности внешнего сервиса.

| Партия | Файл | Страницы | Книг | batch_ts |
|---|---|---|---:|---|
| 1 | batch_01.json | 1-5 | 160 | 2026-11-01 00:00 UTC |
| 2 | batch_02.json | 1-11 | 352 | 2026-11-15 00:00 UTC |

Во второй партии у книг 1342, 84 и 2701 увеличен download_count на 1000.
Так видно не только вставку новых книг со страниц 6-11, но и обновление уже
загруженных строк.

Пересобрать партии:

```bash
python sample_data/make_batches.py
```

Генератор читает fixtures/gutendex/page_01.json ... page_11.json и пишет
batch_01.json и batch_02.json.

Готовые batch_*.json уже лежат рядом, генератор нужен только для пересборки.
Снимки страниц лежат в ветке hw1:
https://github.com/StacyKarpovets/DE_homeworks/tree/hw1/fixtures/gutendex.
Путь к ним задаётся через GUTENDEX_FIXTURES:

```bash
GUTENDEX_FIXTURES=/path/to/fixtures/gutendex python sample_data/make_batches.py
```
