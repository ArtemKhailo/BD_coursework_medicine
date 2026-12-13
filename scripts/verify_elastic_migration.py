"""Повна перевірка відновленого Elasticsearch проти prepared/search_docs.jsonl.

Перевіряє кожен документ за medicine_id та SHA-256 його трьох полів.
Використовує SQLite як тимчасову таблицю, щоб не тримати 222 тис. записів у RAM.
Працює тільки на читання з Elasticsearch.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ("medicine_id", "name", "full_description")


def request_json(url: str, method: str = "GET", data: dict | None = None) -> dict:
    raw = json.dumps(data, ensure_ascii=False).encode("utf-8") if data is not None else None
    req = urllib.request.Request(
        url, data=raw, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            payload = response.read()
            return json.loads(payload) if payload else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {exc.code}: {url}: {detail[:500]}") from exc


def fingerprint(document: dict) -> str:
    values = {key: document[key] for key in FIELDS}
    canonical = json.dumps(values, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def expected_from_file(connection: sqlite3.Connection, filename: Path) -> int:
    total = 0
    with filename.open("r", encoding="utf-8-sig") as source:
        for line_no, line in enumerate(source, 1):
            if not line.strip():
                continue
            data = json.loads(line)
            try:
                key = str(data["medicine_id"])
                digest = fingerprint(data)
                connection.execute(
                    "INSERT INTO expected (medicine_id, digest) VALUES (?, ?)",
                    (key, digest),
                )
            except (KeyError, TypeError, sqlite3.IntegrityError) as exc:
                raise RuntimeError(f"Помилка або дубль у рядку {line_no}: {exc}") from exc
            total += 1
            if total % 20000 == 0:
                connection.commit()
    connection.commit()
    return total


def verify(url: str, index: str, source_file: Path, batch_size: int) -> None:
    if not source_file.is_file():
        raise FileNotFoundError(source_file)
    index_url = f"{url.rstrip('/')}/{urllib.parse.quote(index, safe='')}"
    mapping = request_json(index_url + "/_mapping")
    properties = mapping[index]["mappings"]["properties"]
    required = {
        "medicine_id": "keyword", "name": "text", "full_description": "text"
    }
    for field, expected_type in required.items():
        real_type = properties.get(field, {}).get("type")
        if real_type != expected_type:
            raise RuntimeError(f"Mapping {field}: {real_type!r}, очікувалось {expected_type!r}")
    print("Mapping перевірено: medicine_id=keyword, name/full_description=text", flush=True)

    with tempfile.TemporaryDirectory(prefix="medicine-es-verify-") as dirname:
        conn = sqlite3.connect(str(Path(dirname) / "expected.sqlite3"))
        try:
            conn.execute(
                "CREATE TABLE expected (medicine_id TEXT PRIMARY KEY, digest TEXT NOT NULL, seen INTEGER NOT NULL DEFAULT 0)"
            )
            total = expected_from_file(conn, source_file)
            server_total = int(request_json(index_url + "/_count")["count"])
            print(f"Підготовлений файл: {total:,}; Elasticsearch: {server_total:,}", flush=True)
            if server_total != total:
                raise RuntimeError("Кількість документів не збігається")

            scroll_id = None
            checked = 0
            try:
                result = request_json(
                    index_url + "/_search?scroll=3m",
                    method="POST",
                    data={
                        "size": batch_size,
                        "sort": ["_doc"],
                        "query": {"match_all": {}},
                        "_source": list(FIELDS),
                    },
                )
                while True:
                    scroll_id = result.get("_scroll_id", scroll_id)
                    hits = result["hits"]["hits"]
                    if not hits:
                        break
                    for hit in hits:
                        data = hit["_source"]
                        key = str(data.get("medicine_id", ""))
                        try:
                            digest = fingerprint(data)
                        except (KeyError, TypeError) as exc:
                            raise RuntimeError(f"Документ {key}: відсутні поля: {exc}") from exc
                        row = conn.execute(
                            "SELECT digest, seen FROM expected WHERE medicine_id=?", (key,)
                        ).fetchone()
                        if row is None:
                            raise RuntimeError(f"Зайвий документ у Elasticsearch: {key}")
                        if row[1]:
                            raise RuntimeError(f"Дубль medicine_id у Elasticsearch: {key}")
                        if row[0] != digest:
                            raise RuntimeError(f"Значення полів не збігаються для {key}")
                        conn.execute("UPDATE expected SET seen=1 WHERE medicine_id=?", (key,))
                        checked += 1
                        if checked % 50000 == 0:
                            conn.commit()
                            print(f"Перевірено {checked:,}/{total:,}", flush=True)
                    conn.commit()
                    result = request_json(
                        url.rstrip("/") + "/_search/scroll",
                        method="POST",
                        data={"scroll": "3m", "scroll_id": scroll_id},
                    )
            finally:
                if scroll_id:
                    try:
                        request_json(
                            url.rstrip("/") + "/_search/scroll",
                            method="DELETE",
                            data={"scroll_id": [scroll_id]},
                        )
                    except Exception:
                        pass
            missing = conn.execute("SELECT COUNT(*) FROM expected WHERE seen=0").fetchone()[0]
            if checked != total or missing:
                raise RuntimeError(f"Не збіглися всі записи: перевірено={checked}, відсутніх={missing}")
            print(f"OK: усі {checked:,} документів Elasticsearch побітово збігаються за значеннями полів (SHA-256).")
        finally:
            conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Повна перевірка пошукового індексу після міграції")
    parser.add_argument("--url", default="http://127.0.0.1:9201")
    parser.add_argument("--index", default="medicines")
    parser.add_argument("--file", type=Path, default=ROOT / "prepared" / "search_docs.jsonl")
    parser.add_argument("--batch", type=int, default=500)
    args = parser.parse_args()
    if args.batch <= 0:
        parser.error("--batch має бути додатним")
    verify(args.url, args.index, args.file, args.batch)


if __name__ == "__main__":
    main()
