"""Перевірка стану сховищ (етап 21): MongoDB з кожною шардою, Elasticsearch, Redis.

Кожна перевірка має короткий таймаут і ніколи не кидає винятків: недоступне сховище -
це статус down з поясненням, а не помилка сторінки «Стан системи».

MongoDB перевіряється двома способами:
  * монітор replica set-ів у mongos (connPoolStats): які вузли кожної шарди живі, хто primary;
  * читання даних: count з умовою на перший діапазон шарди, тож mongos надсилає його лише
    на цю шарду. Якщо шарда не відповідає, читання її документів справді не працює.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

from app.domain.entities.shard_stats import ShardPartition
from app.domain.entities.system_health import DEGRADED, DOWN, OK, ComponentHealth, MemberHealth
from app.domain.ports.outbound.health_probe import HealthProbe
from app.infrastructure.persistence.mongo_shard_analytics_adapter import MongoShardAnalyticsAdapter

if TYPE_CHECKING:
    from elasticsearch import AsyncElasticsearch
    from pymongo import AsyncMongoClient
    from redis.asyncio import Redis

logger = logging.getLogger(__name__)

TIMEOUT_S = 2.0


def _ms(started: float) -> float:
    return round((time.perf_counter() - started) * 1000, 1)


def _short(exc: BaseException) -> str:
    text = str(exc) or type(exc).__name__
    return text.split(",")[0][:160]


def members_from_monitor(info: dict[str, Any]) -> tuple[MemberHealth, ...]:
    """Запис replicaSets[...] з connPoolStats -> вузли з роллю і станом."""
    out = []
    for host in info.get("hosts", []):
        role = "primary" if host.get("ismaster") else "secondary" if host.get("secondary") else "unknown"
        ping = host.get("pingTimeMillis")
        out.append(MemberHealth(host=str(host.get("addr", "?")), role=role, ok=bool(host.get("ok")),
                                ping_ms=float(ping) if ping is not None else None))
    return tuple(out)


def status_from_members(members: tuple[MemberHealth, ...]) -> str:
    """Є живий primary - ok (або degraded, якщо частина вузлів недоступна); немає - down."""
    if not members:
        return DOWN
    if not any(m.ok and m.role == "primary" for m in members):
        return DOWN
    return OK if all(m.ok for m in members) else DEGRADED


class MongoHealthProbe(HealthProbe):
    def __init__(self, client: AsyncMongoClient, database: str = "medicine",
                 collection: str = "medicines") -> None:
        self._client = client
        self._ranges = MongoShardAnalyticsAdapter(client, database, collection)
        self._collection = client[database][collection]

    async def check(self) -> list[ComponentHealth]:
        started = time.perf_counter()
        try:
            await asyncio.wait_for(self._client.admin.command("ping"), TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001
            return [ComponentHealth("mongos", "router", DOWN, None, f"не відповідає: {_short(exc)}")]
        result = [ComponentHealth("mongos", "router", OK, _ms(started), "єдина точка входу застосунку")]

        monitor: dict[str, Any] = {}
        try:
            stats = await asyncio.wait_for(self._client.admin.command("connPoolStats"), TIMEOUT_S)
            monitor = stats.get("replicaSets", {})
        except Exception as exc:  # noqa: BLE001
            logger.debug("connPoolStats недоступна: %s", exc)

        if "cfgrs" in monitor:
            members = members_from_monitor(monitor["cfgrs"])
            result.append(ComponentHealth("cfgrs", "config", status_from_members(members), None,
                                          "метадані: діапазони ключів і їхні власники", members))

        try:
            shards = (await asyncio.wait_for(self._client.admin.command("listShards"), TIMEOUT_S))["shards"]
        except Exception as exc:  # noqa: BLE001
            result.append(ComponentHealth("cfgrs", "config", DOWN, None,
                                          f"список шард недоступний: {_short(exc)}"))
            return result

        try:
            partitions = {p.shard: p for p in await asyncio.wait_for(self._ranges.partitions(), TIMEOUT_S)}
        except Exception:  # noqa: BLE001
            partitions = {}

        checks = [self._check_shard(s, monitor.get(s["_id"], {}), partitions.get(s["_id"]))
                  for s in sorted(shards, key=lambda s: s["_id"])]
        result += await asyncio.gather(*checks)
        return result

    async def _check_shard(self, shard: dict, monitor: dict, partition: ShardPartition | None) -> ComponentHealth:
        name = shard["_id"]
        members = members_from_monitor(monitor)
        status = status_from_members(members) if members else OK
        detail = f"{len(members)} вузл(и) у replica set" if members else ""
        latency = None
        if partition is not None and partition.ranges:
            first = ShardPartition(name, (partition.ranges[0],))
            started = time.perf_counter()
            try:
                await asyncio.wait_for(self._collection.count_documents(
                    MongoShardAnalyticsAdapter.partition_filter(first), limit=1,
                    maxTimeMS=int(TIMEOUT_S * 1000)), TIMEOUT_S + 0.5)
                latency = _ms(started)
            except Exception as exc:  # noqa: BLE001
                return ComponentHealth(name, "shard", DOWN, None, f"дані недоступні: {_short(exc)}", members)
        elif not members:
            status, detail = DEGRADED, "немає даних для перевірки і даних монітора"
        if status == DEGRADED and members:
            down = [m.host for m in members if not m.ok]
            detail = f"недоступні вузли: {', '.join(down)}; шарда працює через primary"
        return ComponentHealth(name, "shard", status, latency, detail, members)


class ElasticHealthProbe(HealthProbe):
    def __init__(self, client: AsyncElasticsearch) -> None:
        self._client = client

    async def check(self) -> list[ComponentHealth]:
        started = time.perf_counter()
        try:
            # без повторів: перевірка стану має відповідати швидко і не засмічувати журнал
            client = self._client.options(max_retries=0, request_timeout=TIMEOUT_S)
            response = await asyncio.wait_for(client.cluster.health(), TIMEOUT_S + 0.5)
            health = dict(getattr(response, "body", response))
            color = health.get("status", "red")
        except Exception as exc:  # noqa: BLE001
            return [ComponentHealth("elasticsearch", "search", DOWN, None, f"не відповідає: {_short(exc)}")]
        status = {"green": OK, "yellow": DEGRADED}.get(color, DOWN)
        detail = f"стан кластера: {color}, вузлів: {health.get('number_of_nodes', '?')}"
        return [ComponentHealth("elasticsearch", "search", status, _ms(started), detail)]


class RedisHealthProbe(HealthProbe):
    def __init__(self, client: Redis) -> None:
        self._client = client

    async def check(self) -> list[ComponentHealth]:
        started = time.perf_counter()
        try:
            await asyncio.wait_for(self._client.ping(), TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001
            return [ComponentHealth("redis", "cache", DOWN, None, f"не відповідає: {_short(exc)}")]
        return [ComponentHealth("redis", "cache", OK, _ms(started), "результати пошуку з TTL")]


class Neo4jHealthProbe(HealthProbe):
    """Графова база: аналоги в картці препарату. Без неї решта системи працює."""

    def __init__(self, driver, database: str = "neo4j") -> None:
        self._driver = driver
        self._database = database

    async def check(self) -> list[ComponentHealth]:
        started = time.perf_counter()
        try:
            async def query() -> int:
                async with self._driver.session(database=self._database) as session:
                    result = await session.run("MATCH ()-[r:`МАЄ_АНАЛОГ`]->() RETURN count(r) AS n")
                    record = await result.single()
                    return int(record["n"])
            edges = await asyncio.wait_for(query(), TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001
            return [ComponentHealth("neo4j", "graph", DOWN, None, f"не відповідає: {_short(exc)}")]
        if not edges:
            return [ComponentHealth("neo4j", "graph", DEGRADED, _ms(started),
                                    "граф порожній: python scripts/load_neo4j.py")]
        return [ComponentHealth("neo4j", "graph", OK, _ms(started), f"ребер МАЄ_АНАЛОГ: {edges:,}".replace(",", " "))]
