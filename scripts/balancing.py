"""Динамічне балансування колекції medicines між шардами (доповнення до етапу 13).

Раніше розподіл задавався один раз вручну: під час створення колекції ensure_sharding
розрізав її на 3 діапазони і розносив по шардах. Балансувальник MongoDB при цьому
нічого не робив: він переносить дані, лише коли різниця між шардами перевищує
3 x chunkSize, а за стандартного chunkSize = 128 МБ це 384 МБ, тоді як уся колекція ~154 МіБ.

Цей скрипт вмикає балансування саме для medicines: зменшує chunkSize колекції
(configureCollectionBalancing), тож поріг стає кілька мегабайтів, і балансувальник
сам ділить діапазони та переносить їх між шардами. Після додавання нової шарди
дані автоматично перетікають на неї, після removeShard - автоматично з неї зливаються.

Команди (запуск із кореня репозиторію, кластер має працювати):
    python scripts/balancing.py status                    # стан: шарди, діапазони, обсяги, балансувальник
    python scripts/balancing.py enable --chunk-size 2     # увімкнути динамічне балансування (МБ)
    python scripts/balancing.py watch                     # стежити, як вирівнюються шарди (Ctrl+C - вихід)
    python scripts/balancing.py remove shard5rs           # вивести шарду з кластера (дані з неї переїдуть)
    python scripts/balancing.py reset                     # повернути стандартний chunkSize (128 МБ)
    python scripts/balancing.py disable                   # вимкнути балансування колекції (noBalance)
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pymongo import AsyncMongoClient  # noqa: E402
from pymongo.errors import OperationFailure  # noqa: E402

from app.infrastructure.settings import load_settings  # noqa: E402

COLLECTION = "medicines"
MIB = 1024 * 1024
DEFAULT_CHUNK_MB = 128


# ------------------------------------------------------------ чисті функції (тестуються без БД)
@dataclass
class ShardState:
    shard: str
    chunks: int = 0
    documents: int = 0
    size_bytes: int = 0
    draining: bool = False
    orphans: int = 0            # копії документів, які вже переїхали, але ще не видалені на старій шарді


@dataclass
class ClusterState:
    shards: list[ShardState] = field(default_factory=list)
    chunk_size_mb: int = DEFAULT_CHUNK_MB
    balancer_mode: str = "?"
    in_round: bool = False
    no_balance: bool = False
    compliant: bool | None = None
    violation: str | None = None


def imbalance(shards: list[ShardState]) -> tuple[int, int]:
    """(різниця обсягу між найбільшою і найменшою активною шардою в байтах, кількість активних шард)."""
    active = [s for s in shards if not s.draining]
    if len(active) < 2:
        return 0, 0
    sizes = [s.size_bytes for s in active]
    return max(sizes) - min(sizes), len(active)


def threshold_bytes(chunk_size_mb: int) -> int:
    """Поріг міграції MongoDB 6.0+: різниця обсягу даних понад 3 x chunkSize."""
    return 3 * chunk_size_mb * MIB


def needs_balancing(state: ClusterState) -> bool:
    """Чи потрібне ще перенесення. Головне джерело - оцінка самої MongoDB (balancerCompliant);
    власний розрахунок за порогом - лише запасний варіант, якщо команда недоступна."""
    draining = any(s.draining and s.documents > 0 for s in state.shards)
    if draining:
        return True
    if state.compliant is not None:
        return not state.compliant
    diff, active = imbalance(state.shards)
    return active >= 2 and diff > threshold_bytes(state.chunk_size_mb)


def format_state(state: ClusterState) -> str:
    total_docs = sum(s.documents for s in state.shards) or 1
    lines = [
        f"{'Шарда':<12}{'Діапазонів':>11}{'Документів':>13}{'Частка':>9}{'Обсяг, МіБ':>13}{'Сиріт':>9}",
        "-" * 67,
    ]
    for s in sorted(state.shards, key=lambda x: x.shard):
        mark = "  (виводиться)" if s.draining else ""
        lines.append(f"{s.shard:<12}{s.chunks:>11}{s.documents:>13,}"
                     f"{100 * s.documents / total_docs:>8.1f}%{s.size_bytes / MIB:>13.2f}"
                     f"{s.orphans:>9,}{mark}"
                     .replace(",", " "))
    lines.append("-" * 67)
    lines.append(f"{'Разом':<12}{sum(s.chunks for s in state.shards):>11}"
                 f"{sum(s.documents for s in state.shards):>13,}".replace(",", " "))
    diff, _ = imbalance(state.shards)
    orphans = sum(s.orphans for s in state.shards)
    lines.append("")
    if orphans:
        lines.append(f"Сиріт {orphans} - старі копії перенесених документів; MongoDB видаляє їх із "
                     "затримкою (orphanCleanupDelaySecs, типово 15 хв). У підрахунку вони не враховані."
                     .replace(f"{orphans}", f"{orphans:,}".replace(",", " ")))
    lines.append(f"chunkSize колекції: {state.chunk_size_mb} МБ, поріг міграції: "
                 f"{threshold_bytes(state.chunk_size_mb) / MIB:.0f} МБ, різниця зараз: {diff / MIB:.2f} МіБ")
    lines.append(f"Балансувальник: {state.balancer_mode}"
                 f"{', виконує раунд' if state.in_round else ''}"
                 f"{'; для колекції ВИМКНЕНО (noBalance)' if state.no_balance else ''}")
    if state.compliant is not None:
        verdict = "збалансовано" if state.compliant else f"потрібне балансування ({state.violation})"
        lines.append(f"Стан колекції за MongoDB: {verdict}")
    return "\n".join(lines)


# ------------------------------------------------------------ запити до кластера
async def read_state(client: AsyncMongoClient, database: str) -> ClusterState:
    ns = f"{database}.{COLLECTION}"
    admin = client.admin
    meta = await client.config.collections.find_one({"_id": ns})
    if meta is None:
        raise SystemExit(f"{ns} не шардована. Спершу запустіть python scripts/load_mongo.py")

    shards = {s["_id"]: ShardState(s["_id"], draining=bool(s.get("draining")))
              for s in (await admin.command("listShards"))["shards"]}

    cursor = await client.config.chunks.aggregate([
        {"$match": {"uuid": meta["uuid"]}},
        {"$group": {"_id": "$shard", "n": {"$sum": 1}}},
    ])
    for row in await cursor.to_list(length=None):
        shards.setdefault(row["_id"], ShardState(row["_id"])).chunks = int(row["n"])

    try:
        # MongoDB 6.0.3+: «власні» документи кожної шарди окремо від сиріт після міграцій
        cursor = await admin.aggregate([{"$shardedDataDistribution": {}}, {"$match": {"ns": ns}}])
        rows = await cursor.to_list(length=None)
        for row in rows[0]["shards"] if rows else []:
            state = shards.setdefault(row["shardName"], ShardState(row["shardName"]))
            state.documents = int(row.get("numOwnedDocuments", 0))
            state.size_bytes = int(row.get("ownedSizeBytes", 0))
            state.orphans = int(row.get("numOrphanedDocs", 0))
    except OperationFailure:
        # старіші версії: $collStats рахує і сиріт, тому під час міграцій сума трохи більша
        cursor = await client[database][COLLECTION].aggregate([{"$collStats": {"storageStats": {}}}])
        for row in await cursor.to_list(length=None):
            name = row.get("shard", "?")
            stats = row.get("storageStats", {})
            state = shards.setdefault(name, ShardState(name))
            state.documents = int(stats.get("count", 0))
            state.size_bytes = int(stats.get("size", 0))

    balancer = await admin.command("balancerStatus")
    result = ClusterState(
        shards=list(shards.values()),
        chunk_size_mb=int(meta.get("maxChunkSizeBytes", DEFAULT_CHUNK_MB * MIB)) // MIB,
        balancer_mode=str(balancer.get("mode", "?")),
        in_round=bool(balancer.get("inBalancerRound", False)),
        no_balance=bool(meta.get("noBalance", False)),
    )
    try:
        status = await admin.command("balancerCollectionStatus", ns)
        result.compliant = bool(status.get("balancerCompliant"))
        result.violation = status.get("firstComplianceViolation")
        if status.get("chunkSize"):                       # МБ, як його бачить сам балансувальник
            result.chunk_size_mb = int(status["chunkSize"])
    except OperationFailure:
        pass
    return result


async def enable(client: AsyncMongoClient, database: str, chunk_size_mb: int) -> None:
    ns = f"{database}.{COLLECTION}"
    await client.config.collections.update_one({"_id": ns}, {"$unset": {"noBalance": ""}})
    await client.admin.command("configureCollectionBalancing", ns, chunkSize=chunk_size_mb)
    await client.admin.command("balancerStart")
    print(f"Для {ns} встановлено chunkSize = {chunk_size_mb} МБ, балансувальник увімкнено.")
    print("Стежте за перенесенням: python scripts/balancing.py watch")


async def reset(client: AsyncMongoClient, database: str) -> None:
    ns = f"{database}.{COLLECTION}"
    await client.admin.command("configureCollectionBalancing", ns, chunkSize=0)   # 0 = стандартний
    print(f"Для {ns} повернуто стандартний chunkSize ({DEFAULT_CHUNK_MB} МБ). "
          "Уже перенесені діапазони залишаться на своїх шардах.")


async def disable(client: AsyncMongoClient, database: str) -> None:
    ns = f"{database}.{COLLECTION}"
    await client.config.collections.update_one({"_id": ns}, {"$set": {"noBalance": True}})
    print(f"Балансування {ns} вимкнено (noBalance). Дані більше не переміщуються.")


async def remove(client: AsyncMongoClient, shard: str) -> None:
    result = await client.admin.command("removeShard", shard)
    state = result.get("state")
    print(f"removeShard {shard}: {state}. {result.get('msg', '')}")
    if state in ("started", "ongoing"):
        remaining = result.get("remaining", {})
        if remaining:
            print(f"  залишилось: діапазонів {remaining.get('chunks')}, баз {remaining.get('dbs')}")
        print("  Повторюйте команду, поки стан не стане completed; хід видно в watch.")


async def watch(client: AsyncMongoClient, database: str, interval: float, settle: int) -> None:
    calm = 0
    started = time.perf_counter()
    while True:
        state = await read_state(client, database)
        print(f"\n--- {time.perf_counter() - started:6.0f} с ---")
        print(format_state(state))
        calm = 0 if (needs_balancing(state) or state.in_round) else calm + 1
        if calm >= settle:
            print(f"\nШарди збалансовано ({settle} перевірки поспіль без потреби в перенесенні).")
            return
        await asyncio.sleep(interval)


async def main() -> None:
    parser = argparse.ArgumentParser(description="Динамічне балансування колекції medicines")
    parser.add_argument("--config", default=str(ROOT / "config.yaml"))
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    p = sub.add_parser("enable")
    p.add_argument("--chunk-size", type=int, default=2, help="МБ, від 1 до 1024 (типово 2)")
    p = sub.add_parser("watch")
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--settle", type=int, default=3)
    sub.add_parser("reset")
    sub.add_parser("disable")
    p = sub.add_parser("remove")
    p.add_argument("shard")
    args = parser.parse_args()

    if args.command == "enable" and not 1 <= args.chunk_size <= 1024:
        parser.error("--chunk-size має бути від 1 до 1024 МБ")

    settings = load_settings(args.config)
    client = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=5000)
    db = settings.mongo.database
    try:
        if args.command == "status":
            print(format_state(await read_state(client, db)))
        elif args.command == "enable":
            await enable(client, db, args.chunk_size)
        elif args.command == "watch":
            try:
                await watch(client, db, args.interval, args.settle)
            except (KeyboardInterrupt, asyncio.CancelledError):
                print("\nЗупинено.")
        elif args.command == "reset":
            await reset(client, db)
        elif args.command == "disable":
            await disable(client, db)
        elif args.command == "remove":
            await remove(client, args.shard)
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
