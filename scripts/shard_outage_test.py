"""Тест «шарду відключили під час запису і повернули - дані не втрачено» (етап 21).

Скрипт безперервно пише тестові документи в колекцію outage_test, рівномірно розподілену
по всіх шардах (хешований ключ _id). Поки він працює, зупиніть одну шарду, а потім
поверніть її:

    python scripts/shard_outage_test.py --duration 90
    docker stop mongo-shard2        # в іншому терміналі, через 10-20 с
    docker start mongo-shard2       # ще через 20-30 с

Що відбувається:
  * документи для живих шард записуються далі, для недоступної - повертаються з помилкою;
  * невдалі документи не губляться: вони стоять у черзі повторів і записуються, щойно шарда
    повернеться (повтор безпечний: _id задано наперед, дублікат просто ігнорується);
  * наприкінці скрипт перевіряє, що в базі є КОЖЕН згенерований документ.

Підсумок: «згенеровано N, записано N, втрачено 0». Колекція видаляється наприкінці
(--keep - залишити).
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pymongo  # noqa: E402
from pymongo import AsyncMongoClient  # noqa: E402
from pymongo.errors import BulkWriteError, OperationFailure, PyMongoError  # noqa: E402

from app.infrastructure.settings import load_settings  # noqa: E402

COLLECTION = "outage_test"
DUPLICATE_KEY = 11000


def make_batch(start: int, size: int) -> list[dict]:
    return [{"_id": str(uuid.uuid4()), "n": start + i, "created": time.time()} for i in range(size)]


def failed_documents(batch: list[dict], exc: Exception) -> list[dict]:
    """Документи пакета, які не записано. Дублікати (уже записані раніше) вважаються записаними."""
    if isinstance(exc, BulkWriteError):
        bad = {e["index"] for e in exc.details.get("writeErrors", []) if e.get("code") != DUPLICATE_KEY}
        if exc.details.get("writeConcernErrors"):
            return list(batch)          # немає підтвердження - повторимо весь пакет
        return [doc for i, doc in enumerate(batch) if i in bad]
    return list(batch)                  # таймаут або обрив: невідомо, що записано - повторимо все


async def write(collection, batch: list[dict]) -> tuple[int, list[dict], str | None]:
    """(записано, невдалі, коротка причина)."""
    try:
        result = await collection.insert_many(batch, ordered=False)
        return len(result.inserted_ids), [], None
    except (BulkWriteError, PyMongoError) as exc:
        failed = failed_documents(batch, exc)
        reason = str(exc).split(",")[0][:90]
        return len(batch) - len(failed), failed, reason


async def ensure_collection(client: AsyncMongoClient, database: str) -> None:
    db = client[database]
    await db[COLLECTION].drop()
    try:   # хешований ключ одразу розкладає діапазони по всіх шардах
        await client.admin.command("shardCollection", f"{database}.{COLLECTION}", key={"_id": "hashed"})
        print(f"Колекцію {COLLECTION} зашардовано за хешем _id")
    except OperationFailure as exc:
        print(f"Колекцію не зашардовано ({exc.code}): кластер без шардінгу")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Запис під час відключення шарди")
    parser.add_argument("--config", default=str(ROOT / "config.yaml"))
    parser.add_argument("--duration", type=int, default=90, help="секунд генерації")
    parser.add_argument("--rate", type=int, default=200, help="документів за секунду")
    parser.add_argument("--recover-wait", type=int, default=180, help="скільки чекати повернення шарди")
    parser.add_argument("--keep", action="store_true", help="не видаляти колекцію")
    args = parser.parse_args()

    settings = load_settings(args.config)
    client = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=3000, timeoutMS=5000)
    collection = client[settings.mongo.database][COLLECTION]
    try:
        # Створення і видалення шардованої колекції зачіпає ВСІ шарди, тому на старті
        # кластер має бути повністю робочим. Шарду вимикають уже під час запису.
        with pymongo.timeout(30):
            await ensure_collection(client, settings.mongo.database)
    except PyMongoError as exc:
        print("Не вдалося підготувати колекцію outage_test: одна з шард недоступна.\n"
              "Запустіть скрипт, коли ВСІ шарди працюють (docker start mongo-shardN),\n"
              "а шарду вимикайте вже під час запису.\n"
              f"Помилка: {str(exc).split(',')[0]}")
        await client.close()
        sys.exit(2)

    generated, written, pending, last_reason = 0, 0, [], None
    batch_size = max(1, args.rate // 5)
    started = time.monotonic()
    next_report = started
    print("Пишемо. Зупиніть одну шарду (docker stop mongo-shardN), потім поверніть її (docker start).")
    try:
        while time.monotonic() - started < args.duration:
            tick = time.monotonic()
            batch = make_batch(generated, batch_size)
            generated += len(batch)
            ok, failed, reason = await write(collection, batch)
            written += ok
            pending += failed
            if reason:
                last_reason = reason
            if pending:                                # повтор невдалих, не більше 2 пакетів за раз
                retry, pending = pending[:batch_size * 2], pending[batch_size * 2:]
                ok, failed, reason = await write(collection, retry)
                written += ok
                pending = failed + pending
            if time.monotonic() >= next_report:
                state = f"очікують повтору {len(pending)}" + (f" ({last_reason})" if pending else "")
                print(f"{int(time.monotonic() - started):>4} с: згенеровано {generated}, "
                      f"записано {written}, {state}")
                next_report += 5
                last_reason = None
            await asyncio.sleep(max(0.0, 0.2 - (time.monotonic() - tick)))
    except KeyboardInterrupt:
        print("Генерацію зупинено")

    print(f"Генерацію завершено. Дописуємо {len(pending)} документів, що чекають шарду...")
    deadline = time.monotonic() + args.recover_wait
    while pending and time.monotonic() < deadline:
        ok, pending, reason = await write(collection, pending)
        written += ok
        if pending:
            print(f"  ще {len(pending)}: {reason}")
            await asyncio.sleep(3)

    total = await collection.count_documents({})
    lost = generated - total
    print("\n=== Підсумок ===")
    print(f"Згенеровано: {generated}")
    print(f"У базі:      {total}")
    print(f"Втрачено:    {lost}" + ("  - жоден документ не втрачено" if lost == 0 else ""))
    if pending:
        print(f"Не дочекались шарди: {len(pending)} документів (поверніть шарду і запустіть ще раз)")
    if not args.keep:
        try:
            with pymongo.timeout(30):
                await collection.drop()
        except PyMongoError:
            print("Колекцію outage_test не видалено (шарда ще недоступна) - її прибере наступний запуск")
    await client.close()
    sys.exit(0 if lost == 0 else 1)


if __name__ == "__main__":
    asyncio.run(main())
