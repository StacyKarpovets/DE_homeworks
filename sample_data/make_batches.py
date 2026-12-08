"""Собирает две фиксированные партии книг из снимков Gutendex в fixtures/.

Партия 1: страницы 1-5 (160 книг), дата среза 2026-11-01.
Партия 2: страницы 1-11 (352 книги), дата среза 2026-11-15.

В партии 2 у трёх книг увеличен download_count. Это нужно, чтобы показать
обновление существующих строк и работу SCD2, а не только вставку новых книг.

Запуск из корня репозитория:
    python sample_data/make_batches.py
"""

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(os.getenv("GUTENDEX_FIXTURES", ROOT / "fixtures" / "gutendex"))
OUT = Path(__file__).resolve().parent

BATCHES = [
    {
        "batch_id": 1,
        "batch_ts": "2026-11-01T00:00:00+00:00",
        "pages": range(1, 6),
        "filename": "batch_01.json",
    },
    {
        "batch_id": 2,
        "batch_ts": "2026-11-15T00:00:00+00:00",
        "pages": range(1, 12),
        "filename": "batch_02.json",
    },
]

# Книги, у которых во второй партии меняется download_count.
UPDATED_BOOK_IDS = {1342, 84, 2701}
DOWNLOAD_DELTA = 1000


def load_pages(pages):
    books = {}
    for page in pages:
        path = FIXTURES / f"page_{page:02d}.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        for book in payload["results"]:
            books[int(book["id"])] = book
    return books


def main():
    for batch in BATCHES:
        books = load_pages(batch["pages"])
        if batch["batch_id"] == 2:
            for book_id in UPDATED_BOOK_IDS:
                if book_id in books:
                    books[book_id]["download_count"] += DOWNLOAD_DELTA

        document = {
            "batch_id": batch["batch_id"],
            "batch_ts": batch["batch_ts"],
            "source": "gutendex",
            "page_range": [min(batch["pages"]), max(batch["pages"])],
            "book_count": len(books),
            "books": [books[book_id] for book_id in sorted(books)],
        }
        path = OUT / batch["filename"]
        path.write_text(
            json.dumps(document, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        print(f"{path.name}: {len(books)} books, {path.stat().st_size / 1024:.0f} KB")


if __name__ == "__main__":
    main()
