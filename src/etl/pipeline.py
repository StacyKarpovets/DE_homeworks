"""Функции пайплайна HW2.

Модуль не импортирует Airflow: его можно запускать и из DAG, и из обычного
Python-скрипта. DAG отвечает только за порядок задач и ретраи.
"""

import hashlib
import json
import os
import re
from datetime import datetime
from pathlib import Path

from psycopg2.extras import Json, execute_values

SAMPLE_DATA_DIR = Path(os.getenv("SAMPLE_DATA_DIR", "/opt/airflow/sample_data"))
PIPELINE_NAME = "gutendex"
ALLOWED_QUALITY_TABLES = {"ods.books", "dq.books_bad"}


class QualityCheckError(Exception):
    """Проверка качества нашла нарушения."""


def read_batch(batch_id: int) -> dict:
    """Читает фиксированную партию из sample_data и возвращает метаданные."""
    path = SAMPLE_DATA_DIR / f"batch_{batch_id:02d}.json"
    if not path.exists():
        raise FileNotFoundError(
            f"Нет файла партии {path}. Доступны: "
            + ", ".join(sorted(p.name for p in SAMPLE_DATA_DIR.glob("batch_*.json")))
        )

    document = json.loads(path.read_text(encoding="utf-8"))
    if int(document["batch_id"]) != int(batch_id):
        raise ValueError(
            f"В файле {path.name} batch_id={document['batch_id']}, ожидался {batch_id}"
        )

    books = document.get("books") or []
    if not books:
        raise ValueError(f"Партия {batch_id} пустая")

    seen = set()
    for book in books:
        book_id = int(book["id"])
        if book_id in seen:
            raise ValueError(f"В партии {batch_id} повторяется book_id={book_id}")
        seen.add(book_id)

    return {
        "batch_id": int(batch_id),
        "batch_ts": document["batch_ts"],
        "source_file": path.name,
        "book_count": len(books),
        "path": str(path),
    }


def _books_from_file(path: str):
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    return document["books"]


def payload_hash(book: dict) -> str:
    canonical = json.dumps(book, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _clean_text(value):
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _first_item(values):
    return values[0] if isinstance(values, list) and values else None


def _int_or_none(value):
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def flatten_book(book: dict) -> dict:
    """Превращает объект Gutendex в плоскую строку ODS + дочерние списки."""
    book_id = _int_or_none(book.get("id"))
    title = _clean_text(book.get("title"))
    if book_id is None or not title:
        raise ValueError(f"Некорректная книга: id={book.get('id')!r}, title={book.get('title')!r}")

    authors = book.get("authors") if isinstance(book.get("authors"), list) else []
    first_author = _first_item(authors) or {}
    subjects_raw = book.get("subjects") if isinstance(book.get("subjects"), list) else []
    languages = book.get("languages") if isinstance(book.get("languages"), list) else []
    formats = book.get("formats") if isinstance(book.get("formats"), dict) else {}

    subjects = []
    for subject in subjects_raw:
        text = _clean_text(subject)
        if text and text not in subjects:
            subjects.append(text)

    author_rows = []
    for order, author in enumerate(authors):
        if not isinstance(author, dict):
            continue
        name = _clean_text(author.get("name"))
        if not name:
            continue
        author_rows.append(
            {
                "author_order": order,
                "author_name": name,
                "birth_year": _int_or_none(author.get("birth_year")),
                "death_year": _int_or_none(author.get("death_year")),
            }
        )

    return {
        "book_id": book_id,
        "title": title,
        "primary_author": _clean_text(first_author.get("name")) if isinstance(first_author, dict) else None,
        "author_count": len(author_rows),
        "birth_year": _int_or_none(first_author.get("birth_year")) if isinstance(first_author, dict) else None,
        "death_year": _int_or_none(first_author.get("death_year")) if isinstance(first_author, dict) else None,
        "language": _clean_text(_first_item(languages)),
        "subject_count": len(subjects),
        "download_count": _int_or_none(book.get("download_count")) or 0,
        "is_copyright": bool(book.get("copyright")) if book.get("copyright") is not None else False,
        "media_type": _clean_text(book.get("media_type")),
        "has_epub": "application/epub+zip" in formats,
        "has_html": "text/html" in formats,
        "authors": author_rows,
        "subjects": subjects,
    }


def load_raw(conn, meta: dict) -> dict:
    """Append-only загрузка пакета в raw."""
    books = _books_from_file(meta["path"])
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.batches (batch_id, batch_ts, source_file, book_count)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (batch_id) DO UPDATE
            SET batch_ts = EXCLUDED.batch_ts,
                source_file = EXCLUDED.source_file,
                book_count = EXCLUDED.book_count
            """,
            (meta["batch_id"], meta["batch_ts"], meta["source_file"], meta["book_count"]),
        )

        rows = [
            (meta["batch_id"], int(book["id"]), Json(book), payload_hash(book))
            for book in books
        ]
        execute_values(
            cur,
            """
            INSERT INTO raw.gutendex_books (batch_id, book_id, payload, payload_hash)
            VALUES %s
            ON CONFLICT (batch_id, book_id) DO NOTHING
            """,
            rows,
            page_size=200,
        )

    return {"batch_id": meta["batch_id"], "raw_rows": len(rows)}


def transform_ods(conn, meta: dict) -> dict:
    """Инкрементально переносит из raw в ODS только новые и изменённые книги."""
    batch_id = meta["batch_id"]
    batch_ts = datetime.fromisoformat(meta["batch_ts"].replace("Z", "+00:00"))
    with conn.cursor() as cur:
        cur.execute(
            "SELECT last_batch_id, last_batch_ts FROM etl.load_state "
            "WHERE pipeline_name = %s",
            (PIPELINE_NAME,),
        )
        row = cur.fetchone()
        last_batch_id = int(row[0]) if row else 0
        last_batch_ts = row[1] if row else None
        if batch_id < last_batch_id:
            raise ValueError(
                f"Партия {batch_id} старее уже применённой {last_batch_id}; "
                "устаревшие пакеты не применяются"
            )
        if last_batch_ts is not None and batch_ts < last_batch_ts:
            raise ValueError(
                f"Партия {batch_id} опоздала: batch_ts={batch_ts.isoformat()} "
                f"меньше последнего обработанного {last_batch_ts.isoformat()}"
            )

        cur.execute(
            "SELECT book_id, payload, payload_hash FROM raw.gutendex_books "
            "WHERE batch_id = %s ORDER BY book_id",
            (batch_id,),
        )
        raw_rows = cur.fetchall()
        if not raw_rows:
            raise ValueError(f"В raw нет строк для batch_id={batch_id}")

        cur.execute("SELECT book_id, source_hash FROM ods.books")
        existing = dict(cur.fetchall())

    new_ids = set()
    updated_ids = set()
    unchanged_ids = set()
    for book_id, _payload, source_hash in raw_rows:
        if book_id not in existing:
            new_ids.add(book_id)
        elif existing[book_id] != source_hash:
            updated_ids.add(book_id)
        else:
            unchanged_ids.add(book_id)

    changed_ids = sorted(new_ids | updated_ids)
    flattened = []
    for book_id, payload, source_hash in raw_rows:
        if book_id in new_ids or book_id in updated_ids:
            row = flatten_book(payload)
            row["source_hash"] = source_hash
            flattened.append(row)

    if flattened:
        with conn.cursor() as cur:
            book_values = [
                (
                    row["book_id"],
                    row["title"],
                    row["primary_author"],
                    row["author_count"],
                    row["birth_year"],
                    row["death_year"],
                    row["language"],
                    row["subject_count"],
                    row["download_count"],
                    row["is_copyright"],
                    row["media_type"],
                    row["has_epub"],
                    row["has_html"],
                    batch_id,
                    row["source_hash"],
                    meta["batch_ts"],
                )
                for row in flattened
            ]
            execute_values(
                cur,
                """
                INSERT INTO ods.books (
                    book_id, title, primary_author, author_count, birth_year,
                    death_year, language, subject_count, download_count,
                    is_copyright, media_type, has_epub, has_html,
                    source_batch_id, source_hash, updated_at
                ) VALUES %s
                ON CONFLICT (book_id) DO UPDATE SET
                    title = EXCLUDED.title,
                    primary_author = EXCLUDED.primary_author,
                    author_count = EXCLUDED.author_count,
                    birth_year = EXCLUDED.birth_year,
                    death_year = EXCLUDED.death_year,
                    language = EXCLUDED.language,
                    subject_count = EXCLUDED.subject_count,
                    download_count = EXCLUDED.download_count,
                    is_copyright = EXCLUDED.is_copyright,
                    media_type = EXCLUDED.media_type,
                    has_epub = EXCLUDED.has_epub,
                    has_html = EXCLUDED.has_html,
                    source_batch_id = EXCLUDED.source_batch_id,
                    source_hash = EXCLUDED.source_hash,
                    updated_at = EXCLUDED.updated_at
                """,
                book_values,
                page_size=200,
            )

            cur.execute("DELETE FROM ods.book_authors WHERE book_id = ANY(%s)", (changed_ids,))
            cur.execute("DELETE FROM ods.book_subjects WHERE book_id = ANY(%s)", (changed_ids,))

            author_values = []
            subject_values = []
            for row in flattened:
                for author in row["authors"]:
                    author_values.append(
                        (
                            row["book_id"],
                            author["author_order"],
                            author["author_name"],
                            author["birth_year"],
                            author["death_year"],
                        )
                    )
                for subject in row["subjects"]:
                    subject_values.append((row["book_id"], subject))

            if author_values:
                execute_values(
                    cur,
                    "INSERT INTO ods.book_authors "
                    "(book_id, author_order, author_name, birth_year, death_year) VALUES %s",
                    author_values,
                    page_size=500,
                )
            if subject_values:
                execute_values(
                    cur,
                    "INSERT INTO ods.book_subjects (book_id, subject) VALUES %s",
                    subject_values,
                    page_size=500,
                )

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl.load_state
                (pipeline_name, last_batch_id, last_batch_ts, updated_at)
            VALUES (%s, %s, %s, NOW())
            ON CONFLICT (pipeline_name) DO UPDATE
            SET last_batch_id = GREATEST(etl.load_state.last_batch_id, EXCLUDED.last_batch_id),
                last_batch_ts = GREATEST(etl.load_state.last_batch_ts, EXCLUDED.last_batch_ts),
                updated_at = NOW()
            """,
            (PIPELINE_NAME, batch_id, meta["batch_ts"]),
        )

    return {
        "batch_id": batch_id,
        "new": len(new_ids),
        "updated": len(updated_ids),
        "unchanged": len(unchanged_ids),
    }


def run_quality_checks(conn, table: str = "ods.books", batch_id=None, run_id=None) -> list:
    """Выполняет проверки и пишет результаты в dq.check_results.

    Если нарушений нет, возвращает список результатов. Если есть, пишет их
    и бросает QualityCheckError: DAG превратит это в failed задачи.
    """
    if table not in ALLOWED_QUALITY_TABLES:
        raise ValueError(f"Недопустимая таблица для проверок: {table}")
    if not re.fullmatch(r"[a-z_]+\.[a-z_]+", table):
        raise ValueError(f"Некорректное имя таблицы: {table}")

    checks = [
        (
            "birth_year_range",
            f"SELECT COUNT(*) FROM {table} "
            "WHERE birth_year IS NOT NULL AND (birth_year < -3000 OR birth_year > 2100)",
        ),
        (
            "death_year_order",
            f"SELECT COUNT(*) FROM {table} "
            "WHERE birth_year IS NOT NULL AND death_year IS NOT NULL "
            "AND death_year < birth_year",
        ),
        (
            "language_format",
            f"SELECT COUNT(*) FROM {table} "
            "WHERE language IS NOT NULL AND language !~ '^[a-z]{2,3}$'",
        ),
    ]

    if table == "ods.books":
        checks.extend(
            [
                (
                    "author_count_mismatch",
                    "SELECT COUNT(*) FROM ods.books b "
                    "LEFT JOIN (SELECT book_id, COUNT(*) AS c FROM ods.book_authors "
                    "GROUP BY book_id) a USING (book_id) "
                    "WHERE b.author_count <> COALESCE(a.c, 0)",
                ),
                (
                    "subject_count_mismatch",
                    "SELECT COUNT(*) FROM ods.books b "
                    "LEFT JOIN (SELECT book_id, COUNT(*) AS c FROM ods.book_subjects "
                    "GROUP BY book_id) s USING (book_id) "
                    "WHERE b.subject_count <> COALESCE(s.c, 0)",
                ),
                (
                    "orphan_authors",
                    "SELECT COUNT(*) FROM ods.book_authors a "
                    "LEFT JOIN ods.books b USING (book_id) WHERE b.book_id IS NULL",
                ),
                (
                    "orphan_subjects",
                    "SELECT COUNT(*) FROM ods.book_subjects s "
                    "LEFT JOIN ods.books b USING (book_id) WHERE b.book_id IS NULL",
                ),
            ]
        )
        if batch_id is not None:
            checks.append(
                (
                    "raw_batch_completeness",
                    "SELECT ABS("
                    "(SELECT COUNT(*) FROM raw.gutendex_books WHERE batch_id = %s) - "
                    "(SELECT book_count FROM raw.batches WHERE batch_id = %s))",
                )
            )

    results = []
    with conn.cursor() as cur:
        for name, sql in checks:
            params = (batch_id, batch_id) if name == "raw_batch_completeness" else None
            cur.execute(sql, params)
            violations = int(cur.fetchone()[0])
            passed = violations == 0
            results.append(
                {
                    "table_name": table,
                    "check_name": name,
                    "violations": violations,
                    "passed": passed,
                }
            )
            cur.execute(
                """
                INSERT INTO dq.check_results
                    (run_id, table_name, check_name, violations, passed)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (run_id, table, name, violations, passed),
            )

    failed = [item for item in results if not item["passed"]]
    if failed:
        # Результаты должны остаться в dq.check_results даже при падении задачи.
        conn.commit()
        details = "; ".join(
            f"{item['check_name']}: {item['violations']}" for item in failed
        )
        raise QualityCheckError(f"Проверки качества не прошли: {details}")

    return results


def update_scd2(conn, meta: dict) -> dict:
    """Закрывает старые версии изменённых книг и открывает новые."""
    batch_id = meta["batch_id"]
    batch_ts = meta["batch_ts"]

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE dds.books_history h
            SET valid_to = %s,
                is_current = FALSE
            FROM ods.books o
            WHERE h.book_id = o.book_id
              AND h.is_current
              AND (h.title, h.primary_author, h.download_count)
                  IS DISTINCT FROM (o.title, o.primary_author, o.download_count)
            """,
            (batch_ts,),
        )
        closed = cur.rowcount

        cur.execute(
            """
            INSERT INTO dds.books_history (
                book_id, version, title, primary_author, download_count,
                batch_id, valid_from, valid_to, is_current
            )
            SELECT
                o.book_id,
                COALESCE(
                    (SELECT MAX(h.version) FROM dds.books_history h
                     WHERE h.book_id = o.book_id), 0
                ) + 1,
                o.title,
                o.primary_author,
                o.download_count,
                %s,
                %s,
                NULL,
                TRUE
            FROM ods.books o
            WHERE NOT EXISTS (
                SELECT 1 FROM dds.books_history h
                WHERE h.book_id = o.book_id AND h.is_current
            )
            """,
            (batch_id, batch_ts),
        )
        opened = cur.rowcount

    return {"batch_id": batch_id, "closed_versions": closed, "opened_versions": opened}
