"""Генерація синтетичних продажів препаратів (колекція sales) для статистики за датами.

У датасеті немає ні продажів, ні дат, тому продажі генеруються:
  * період - останні --days днів до --end включно (типово 90 днів до 13.12.2026);
  * у будні продажів більше, у вихідні менше, з легким зростанням до кінця періоду;
  * популярні препарати продаються частіше (розподіл, близький до закону Ципфа);
  * кількість - 1-3 упаковки, ціна упаковки - ціна препарату з каталогу;
  * час продажу - з 06:00 до 19:00 за UTC (8:00-21:00 або 9:00-22:00 за Києвом), тож кожен
    продаж лежить у межах однієї доби UTC, і групування за днями не залежить від часового поясу.

Документ продажу містить копію полів препарату (назва, клас, виробник, рецептурність).
Це денормалізація: статистика не потребує об'єднання з medicines через різні шарди.

Колекція шардується за ключем {medicine_id: 1, sold_at: 1}. medicine_id стоїть першим, бо
монотонна дата на першому місці зробила б «гарячу» шарду: усі нові продажі йшли б на одну.
Через це продажі кожного дня розкидані по всіх шардах, і підсумок за днями - це map-reduce.

Запуск із кореня репозиторію (кластер працює, medicines завантажено):
    python scripts/generate_sales.py --drop
    python scripts/generate_sales.py --drop --days 30 --orders-per-day 1000
"""
from __future__ import annotations

import argparse
import asyncio
import random
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bson.min_key import MinKey  # noqa: E402
from pymongo import ASCENDING, AsyncMongoClient  # noqa: E402
from pymongo.errors import OperationFailure  # noqa: E402

from app.infrastructure.settings import load_settings  # noqa: E402

COLLECTION = "sales"
SHARD_KEY = [("medicine_id", ASCENDING), ("sold_at", ASCENDING)]
WEEKDAY_FACTOR = [1.0, 1.0, 1.05, 1.0, 1.1, 0.8, 0.65]        # пн ... нд
HEX_SPLITS = list("123456789abcdef")                          # 16 діапазонів за першою цифрою id


def day_count(day: date, start: date, days: int, base: int, rng: random.Random) -> int:
    """Скільки продажів у цей день: день тижня, тренд зростання і випадкове коливання."""
    trend = 1.0 + 0.15 * (day - start).days / max(days - 1, 1)
    return max(1, int(base * WEEKDAY_FACTOR[day.weekday()] * trend * rng.uniform(0.9, 1.1)))


def popularity_weights(n: int, exponent: float = 0.8) -> list[float]:
    """Вага i-го препарату ~ 1 / (i+1)^exponent: кілька дуже популярних, довгий хвіст."""
    return [1.0 / (i + 1) ** exponent for i in range(n)]


def make_sale(medicine: dict, day: date, rng: random.Random) -> dict:
    sold_at = datetime(day.year, day.month, day.day, 6, 0, tzinfo=timezone.utc) + timedelta(
        seconds=rng.randrange(13 * 3600))                     # 06:00-19:00 UTC
    quantity = rng.choices([1, 2, 3], weights=[70, 22, 8] if medicine["is_prescription"] else [55, 30, 15])[0]
    price = round(float(medicine["price"]), 2)
    sale_id = str(uuid.UUID(int=rng.getrandbits(128), version=4))
    return {
        "_id": sale_id,
        "medicine_id": medicine["medicine_id"],
        "name": medicine["name"],
        "therapeutic_class": medicine["therapeutic_class"],
        "manufacturer": medicine["manufacturer"],
        "is_prescription": bool(medicine["is_prescription"]),
        "quantity": quantity,
        "unit_price": price,
        "total": round(price * quantity, 2),
        "sold_at": sold_at,
    }


async def ensure_sharding(client: AsyncMongoClient, database: str) -> bool:
    """Шардує порожню колекцію sales і ділить її на 16 діапазонів, рознесених по шардах."""
    admin = client.admin
    ns = f"{database}.{COLLECTION}"
    try:
        shards = sorted(s["_id"] for s in (await admin.command("listShards"))["shards"])
    except OperationFailure:
        print("Кластер не шардований (наприклад, Atlas): колекція sales буде звичайною.")
        return False
    if await client.config.collections.find_one({"_id": ns, "dropped": {"$ne": True}}):
        return True

    collection = client[database][COLLECTION]
    await collection.create_index(SHARD_KEY, name="shard_key")
    await admin.command("shardCollection", ns, key=dict(SHARD_KEY))
    for digit in HEX_SPLITS:
        await admin.command("split", ns, middle={"medicine_id": digit, "sold_at": MinKey()})

    meta = await client.config.collections.find_one({"_id": ns})
    cursor = client.config.chunks.find({"uuid": meta["uuid"]}).sort("min", 1)
    for i, chunk in enumerate(await cursor.to_list(length=None)):
        target = shards[i % len(shards)]
        if chunk["shard"] != target:
            await admin.command("moveChunk", ns, bounds=[chunk["min"], chunk["max"]], to=target)
    try:   # динамічне балансування, як і для medicines (scripts/balancing.py)
        await admin.command("configureCollectionBalancing", ns, chunkSize=2)
    except OperationFailure:
        pass
    print(f"Колекцію {ns} зашардовано за {dict(SHARD_KEY)}: 16 діапазонів на {len(shards)} шардах")
    return True


async def main() -> None:
    parser = argparse.ArgumentParser(description="Генерація продажів препаратів")
    parser.add_argument("--config", default=str(ROOT / "config.yaml"))
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--end", type=date.fromisoformat, default=date(2026, 12, 13))
    parser.add_argument("--orders-per-day", type=int, default=2200)
    parser.add_argument("--products", type=int, default=20000, help="скільки препаратів продається")
    parser.add_argument("--batch", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--drop", action="store_true", help="видалити наявну колекцію sales")
    args = parser.parse_args()

    settings = load_settings(args.config)
    rng = random.Random(args.seed)
    client = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=5000)
    db = client[settings.mongo.database]
    try:
        cursor = await db["medicines"].aggregate([
            {"$sample": {"size": args.products}},
            {"$project": {"_id": 0, "medicine_id": 1, "name": 1, "therapeutic_class": 1,
                          "manufacturer": 1, "is_prescription": 1, "price": 1}},
        ])
        medicines = await cursor.to_list(length=None)
        if not medicines:
            sys.exit("Колекція medicines порожня: спершу python scripts/load_mongo.py")
        medicines.sort(key=lambda m: m["medicine_id"])        # стабільний порядок для seed
        rng.shuffle(medicines)
        weights = popularity_weights(len(medicines))

        if args.drop:
            await db[COLLECTION].drop()
            print("Колекцію sales видалено")
        await ensure_sharding(client, settings.mongo.database)
        await db[COLLECTION].create_index([("sold_at", ASCENDING)], name="sold_at")

        start = args.end - timedelta(days=args.days - 1)
        started = time.perf_counter()
        total, batch = 0, []
        for offset in range(args.days):
            day = start + timedelta(days=offset)
            for medicine in rng.choices(medicines, weights=weights,
                                        k=day_count(day, start, args.days, args.orders_per_day, rng)):
                batch.append(make_sale(medicine, day, rng))
                if len(batch) >= args.batch:
                    await db[COLLECTION].insert_many(batch, ordered=False)
                    total += len(batch)
                    batch = []
        if batch:
            await db[COLLECTION].insert_many(batch, ordered=False)
            total += len(batch)
        elapsed = time.perf_counter() - started
        print(f"Записано {total} продажів за {start} - {args.end} ({elapsed:.1f} с, "
              f"{total / max(elapsed, 1e-9):.0f} док/с)")

        try:
            cursor = await db[COLLECTION].aggregate([{"$collStats": {"count": {}}}])
            rows = await cursor.to_list(length=None)
            for row in sorted(rows, key=lambda r: r.get("shard", "")):
                print(f"  {row.get('shard', 'без шардінгу')}: {row.get('count', 0)}")
        except OperationFailure:
            pass
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
