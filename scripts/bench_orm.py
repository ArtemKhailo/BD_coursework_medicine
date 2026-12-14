"""Порівняння PyMongo-драйвера і ODM Beanie (етап 17) на тих самих операціях порту.

Читання виконуються на основній колекції medicines, запис - в окрему колекцію
medicines_orm_bench, яка видаляється після кожного прогону. Обидва адаптери чергуються
(driver, odm, driver, odm, ...), щоб кеш MongoDB однаково прогрівався для обох.
Окремо вимірюється лише перетворення документа на сутність Medicine, без мережі.

Запуск (кластер працює, medicines завантажено):
    python scripts/bench_orm.py
    python scripts/bench_orm.py --reads 2000 --batches 20 --repeat 5
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import statistics
import sys
import time
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pymongo import AsyncMongoClient  # noqa: E402

from app.infrastructure.persistence.mongo_document_adapter import MongoDocumentAdapter  # noqa: E402
from app.infrastructure.persistence.odm import BeanieDocumentAdapter, MedicineDocument  # noqa: E402
from app.infrastructure.settings import load_settings  # noqa: E402

BENCH_COLLECTION = "medicines_orm_bench"
FILTERS = {"is_prescription": False, "in_stock": True, "price_max": 300}
RESULTS = ROOT / "results" / "orm"


class BenchMedicineDocument(MedicineDocument):
    """Та сама модель, але в окремій колекції для тесту запису."""
    class Settings:
        name = BENCH_COLLECTION


async def timed(n: int, call) -> float:
    """Операцій за секунду для n послідовних викликів."""
    started = time.perf_counter()
    for i in range(n):
        await call(i)
    return n / (time.perf_counter() - started)


async def run_reads(repo, ids: list[UUID], reads: int) -> dict[str, float]:
    return {
        "get_by_id": await timed(reads, lambda i: repo.get_by_id(ids[i % len(ids)])),
        "by_ids (20)": await timed(reads // 10, lambda i: repo.by_ids(ids[i * 20 % len(ids):][:20])),
        "find (20)": await timed(reads // 10, lambda i: repo.find(FILTERS, limit=20, offset=i * 20)),
        "count": await timed(max(reads // 100, 5), lambda i: repo.count(FILTERS)),
    }


async def run_writes(client, database: str, repo, batches, drop) -> float:
    await drop()
    started = time.perf_counter()
    total = 0
    for batch in batches:
        total += await repo.create_many(batch)
    elapsed = time.perf_counter() - started
    await drop()
    return total / elapsed


def mapping_speed(raw: list[dict]) -> dict[str, float]:
    """Документів за секунду: словник MongoDB -> Medicine (лише процесор)."""
    started = time.perf_counter()
    for doc in raw:
        MongoDocumentAdapter._from_document(doc)
    driver = len(raw) / (time.perf_counter() - started)
    started = time.perf_counter()
    for doc in raw:
        MedicineDocument.model_validate({**doc, "id": doc["_id"]}).to_entity()
    odm = len(raw) / (time.perf_counter() - started)
    return {"driver": driver, "odm": odm}


async def main() -> None:
    parser = argparse.ArgumentParser(description="PyMongo проти Beanie")
    parser.add_argument("--config", default=str(ROOT / "config.yaml"))
    parser.add_argument("--reads", type=int, default=1000, help="запитів get_by_id за прогін")
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--batches", type=int, default=10)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()

    settings = load_settings(args.config)
    client = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=5000)
    db_name = settings.mongo.database
    try:
        driver = MongoDocumentAdapter(client, db_name)
        odm = BeanieDocumentAdapter(client, db_name)
        await odm.init()
        driver_w = MongoDocumentAdapter(client, db_name, BENCH_COLLECTION)
        odm_w = BeanieDocumentAdapter(client, db_name, BenchMedicineDocument)
        await odm_w.init()

        cursor = await client[db_name]["medicines"].aggregate(
            [{"$sample": {"size": max(args.reads, args.batch * args.batches)}}])
        raw = await cursor.to_list(length=None)
        if not raw:
            sys.exit("Колекція medicines порожня: спершу python scripts/load_mongo.py")
        ids = [UUID(d["_id"]) for d in raw[:args.reads]]
        sample = [MongoDocumentAdapter._from_document(d) for d in raw]

        async def drop():
            await client[db_name][BENCH_COLLECTION].drop()

        rows: dict[tuple[str, str], list[float]] = {}
        for r in range(args.repeat):
            for name, repo, writer in (("driver", driver, driver_w), ("odm", odm, odm_w)):
                for op, value in (await run_reads(repo, ids, args.reads)).items():
                    rows.setdefault((op, name), []).append(value)
                batches = [[replace(m, medicine_id=uuid4()) for m in sample[i:i + args.batch]]
                           for i in range(0, args.batch * args.batches, args.batch)]
                write = await run_writes(client, db_name, writer, batches, drop)
                rows.setdefault((f"create_many ({args.batch})", name), []).append(write)
            print(f"прогін {r + 1}/{args.repeat} завершено")
        for name, value in mapping_speed(raw).items():
            rows[("мапінг документа", name)] = [value]

        RESULTS.mkdir(parents=True, exist_ok=True)
        out = RESULTS / "bench_orm.csv"
        ops = list(dict.fromkeys(op for op, _ in rows))
        print(f"\n{'Операція':<22}{'Драйвер, оп/с':>16}{'ODM, оп/с':>14}{'ODM / драйвер':>16}")
        print("-" * 68)
        with out.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["operation", "driver_ops", "odm_ops", "ratio"])
            for op in ops:
                d = statistics.median(rows[(op, "driver")])
                o = statistics.median(rows[(op, "odm")])
                writer.writerow([op, f"{d:.1f}", f"{o:.1f}", f"{o / d:.3f}"])
                print(f"{op:<22}{d:>16,.0f}{o:>14,.0f}{o / d:>15.0%}".replace(",", " "))
        print(f"\nМедіана {args.repeat} прогонів. Записи для документів - доків/с. Результат: {out}")
    finally:
        await client[db_name][BENCH_COLLECTION].drop()
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
