"""Read-only verification of the Medicine Catalog MongoDB server migration.

Compares all application documents, collection types/options and indexes.
No data is written to either database.

Usage (from the project root):
    python scripts/verify_mongo_migration.py

Requirements: pymongo>=4
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from contextlib import ExitStack

from bson import json_util
from pymongo import ASCENDING, MongoClient
from pymongo.errors import PyMongoError

COLLECTIONS = ("medicines", "search_log", "ingest_log")


def canonical_json(document: dict) -> bytes:
    """Preserve BSON types while ignoring irrelevant field order."""
    return json_util.dumps(
        document,
        json_options=json_util.CANONICAL_JSON_OPTIONS,
        sort_keys=True,
        ensure_ascii=False,
    ).encode("utf-8")


def collection_metadata(database, name: str) -> dict:
    info = next(iter(database.list_collections(filter={"name": name})), None)
    if info is None:
        raise ValueError(f"Колекцію {name!r} не знайдено")
    return {"type": info["type"], "options": info.get("options", {})}


def indexes(database, name: str) -> dict:
    result = {}
    for index in database[name].list_indexes():
        options = dict(index)
        options.pop("v", None)  # Internal index format version
        options.pop("ns", None)
        result[options["name"]] = options
    return result


def compare_collection(
    source_db, target_db, name: str, *, allow_target_extra: bool = False
) -> int:
    source_meta = collection_metadata(source_db, name)
    target_meta = collection_metadata(target_db, name)
    if canonical_json(source_meta) != canonical_json(target_meta):
        raise ValueError(f"{name}: тип або налаштування колекції не збігаються")

    if canonical_json(indexes(source_db, name)) != canonical_json(indexes(target_db, name)):
        raise ValueError(f"{name}: індекси не збігаються")

    source_count = source_db[name].count_documents({})
    target_count = target_db[name].count_documents({})
    if allow_target_extra:
        if target_count < source_count:
            raise ValueError(
                f"{name}: у цілі менше документів, ніж у джерелі: "
                f"джерело={source_count}, ціль={target_count}"
            )
    elif source_count != target_count:
        raise ValueError(
            f"{name}: різна кількість документів: джерело={source_count}, ціль={target_count}"
        )

    print(
        f"\n{name}: джерело={source_count:,}, ціль={target_count:,}; "
        "структура та індекси збігаються",
        flush=True,
    )
    hashes = [hashlib.sha256(), hashlib.sha256()]
    checked = 0

    if allow_target_extra:
        # Журнал може поповнюватися після відновлення. Кожен запис із джерела
        # має зберегтися в цілі з тим самим _id і незмінним BSON-вмістом.
        with source_db[name].find({}).sort("_id", ASCENDING).batch_size(1000) as cursor:
            for original in cursor:
                if "_id" not in original:
                    raise ValueError(f"{name}: у документі джерела немає _id")
                restored = target_db[name].find_one({"_id": original["_id"]})
                if restored is None:
                    raise ValueError(
                        f"{name}: відсутній початковий документ "
                        f"_id={original['_id']!s}"
                    )
                a, b = canonical_json(original), canonical_json(restored)
                if a != b:
                    raise ValueError(
                        f"{name}: змінено початковий документ "
                        f"_id={original['_id']!s}"
                    )
                hashes[0].update(a + b"\n")
                hashes[1].update(b + b"\n")
                checked += 1
                if checked % 50_000 == 0:
                    print(f"  Перевірено {checked:,}/{source_count:,}", flush=True)
    else:
        # Каталог має збігатися точно: ні втрачених, ні додаткових документів.
        # Читаємо впорядковані потоки, не завантажуючи каталог цілком у RAM.
        with ExitStack() as stack:
            cursors = [
                stack.enter_context(
                    db[name].find({}).sort("_id", ASCENDING).batch_size(1000)
                )
                for db in (source_db, target_db)
            ]
            for first, second in zip(*cursors):
                a = canonical_json(first)
                b = canonical_json(second)
                if a != b:
                    raise ValueError(
                        f"{name}: відрізняється документ на позиції {checked + 1}; "
                        f"source _id={first.get('_id')!s}, target _id={second.get('_id')!s}"
                    )
                hashes[0].update(a + b"\n")
                hashes[1].update(b + b"\n")
                checked += 1
                if checked % 50_000 == 0:
                    print(f"  Перевірено {checked:,}/{source_count:,}", flush=True)

    if checked != source_count:
        raise ValueError(
            f"{name}: прочитано {checked} документів замість {source_count}"
        )
    if hashes[0].digest() != hashes[1].digest():
        raise ValueError(f"{name}: контрольні суми не збігаються")

    print(
        f"  OK: {checked:,} початкових документів збігаються; "
        f"SHA-256 {hashes[0].hexdigest()}",
        flush=True,
    )
    if allow_target_extra:
        print(
            f"  Додаткових документів у цілі після міграції: "
            f"{target_count - source_count:,} (допустимо для журналу)",
            flush=True,
        )
    return checked


def main() -> int:
    parser = argparse.ArgumentParser(description="Перевірка міграції MongoDB Medicine Catalog")
    parser.add_argument("--source", default="mongodb://127.0.0.1:27017")
    parser.add_argument("--target", default="mongodb://127.0.0.1:27028")
    parser.add_argument("--database", default="medicine")
    parser.add_argument(
        "--allow-target-extra-logs", action="store_true",
        help="Дозволити нові записи у цільових search_log та ingest_log; "
             "оригінальні записи звіряються повністю за BSON-вмістом",
    )
    args = parser.parse_args()

    try:
        with MongoClient(args.source, serverSelectionTimeoutMS=10_000) as source, \
             MongoClient(args.target, serverSelectionTimeoutMS=10_000) as target:
            source.admin.command("ping")
            target.admin.command("ping")
            print("З'єднання з обома MongoDB успішне. Працюємо лише на читання.")
            total = sum(
                compare_collection(
                    source[args.database], target[args.database], name,
                    allow_target_extra=(
                        args.allow_target_extra_logs and name in ("search_log", "ingest_log")
                    ),
                )
                for name in COLLECTIONS
            )
            print(
                f"\nМІГРАЦІЮ MONGODB ПЕРЕВІРЕНО: {total:,} "
                "початкових документів збережені без змін."
            )
            return 0
    except (PyMongoError, ValueError, OSError) as exc:
        print(f"\nПОМИЛКА ПЕРЕВІРКИ: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
