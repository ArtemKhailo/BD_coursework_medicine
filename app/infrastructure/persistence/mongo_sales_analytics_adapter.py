"""Адаптер MongoDB для SalesAnalytics: статистика продажів з кожної шарди окремо.

Колекція sales шардована за {medicine_id, sold_at}. Партиції (діапазони ключа на кожній
шарді) і умови «документ у діапазонах шарди» беруться з того самого механізму, що й для
каталогу (MongoShardAnalyticsAdapter): config.chunks -> умови-«коробки» -> mongos надсилає
map-запит лише на шарду-власника.
"""
from __future__ import annotations

import logging
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from pymongo.errors import OperationFailure

from app.domain.entities.sales_stats import (
    SALES_GROUPS, SALES_TIMEZONE, SalesNativeAggregation, SalesPartial, SalesShardPartial,
)
from app.domain.entities.shard_stats import ShardPartition
from app.domain.ports.outbound.sales_analytics import SalesAnalytics
from app.domain.services.sales_reducer import SalesReducer
from app.infrastructure.persistence.mongo_shard_analytics_adapter import MongoShardAnalyticsAdapter

if TYPE_CHECKING:
    from pymongo import AsyncMongoClient

logger = logging.getLogger(__name__)

SALES_COLLECTION = "sales"


def day_bounds(date_from: date | None, date_to: date | None) -> dict[str, Any]:
    """Умова на sold_at: [початок date_from, початок наступного дня після date_to) за UTC."""
    tz = timezone.utc
    cond: dict[str, Any] = {}
    if date_from is not None:
        cond["$gte"] = datetime.combine(date_from, dtime.min, tz)
    if date_to is not None:
        cond["$lt"] = datetime.combine(date_to + timedelta(days=1), dtime.min, tz)
    return {"sold_at": cond} if cond else {}


def sales_pipeline(match: dict[str, Any], group_by: str) -> list[dict[str, Any]]:
    """Часткові підсумки: лише суми, кількості, мінімуми й максимуми."""
    if group_by not in SALES_GROUPS:
        raise ValueError(f"Групування за {group_by} не підтримується")
    if group_by == "day":
        key: dict[str, Any] = {
            "k": {"$dateToString": {"format": "%Y-%m-%d", "date": "$sold_at", "timezone": SALES_TIMEZONE}},
            "s": "$therapeutic_class",
        }
    else:
        key = {"k": f"${group_by}"}
    return [
        {"$match": match},
        {"$group": {
            "_id": key,
            "orders": {"$sum": 1},
            "units": {"$sum": "$quantity"},
            "revenue": {"$sum": "$total"},
            "price_min": {"$min": "$unit_price"},
            "price_max": {"$max": "$unit_price"},
        }},
    ]


def to_partial(row: dict[str, Any]) -> SalesPartial:
    key = row["_id"]
    return SalesPartial(
        key=str(key.get("k") or "не вказано"),
        sub_key=key.get("s"),
        orders=int(row["orders"]),
        units=int(row["units"]),
        revenue=float(row["revenue"]),
        price_min=float(row["price_min"]),
        price_max=float(row["price_max"]),
    )


class MongoSalesAnalyticsAdapter(SalesAnalytics):
    def __init__(self, client: AsyncMongoClient, database: str = "medicine",
                 collection: str = SALES_COLLECTION, read_preference=None) -> None:
        self._db = client[database]
        self._collection_name = collection
        self._collection = (self._db[collection].with_options(read_preference=read_preference)
                            if read_preference is not None else self._db[collection])
        # Розміщення діапазонів читає той самий код, що й для каталогу, лише для іншої колекції.
        self._ranges = MongoShardAnalyticsAdapter(client, database, collection, read_preference)

    async def partitions(self) -> list[ShardPartition]:
        return await self._ranges.partitions()

    async def _explain(self, pipeline: list[dict[str, Any]]) -> dict[str, Any]:
        try:
            return await self._db.command("aggregate", self._collection_name,
                                          pipeline=pipeline, explain=True)
        except OperationFailure as exc:
            logger.info("MongoDB: explain недоступний (%s)", exc)
            return {}

    async def map_partition(self, partition: ShardPartition, group_by: str,
                            date_from: date | None, date_to: date | None) -> SalesShardPartial:
        dates = day_bounds(date_from, date_to)
        ranges = MongoShardAnalyticsAdapter.partition_filter(partition)
        # $and, бо умова діапазону шарди теж може містити поле sold_at (друге поле ключа)
        match = {"$and": [dates, ranges]} if dates and ranges else (dates or ranges)
        pipeline = sales_pipeline(match, group_by)
        started = time.perf_counter()
        cursor = await self._collection.aggregate(pipeline)
        rows = await cursor.to_list(length=None)
        elapsed = (time.perf_counter() - started) * 1000
        plan = await self._explain(pipeline)
        return SalesShardPartial(
            shard=partition.shard,
            groups=[to_partial(row) for row in rows],
            elapsed_ms=elapsed,
            targeted=sorted(plan.get("shards", {}).keys()),
        )

    async def aggregate(self, group_by: str, date_from: date | None,
                        date_to: date | None) -> SalesNativeAggregation:
        pipeline = sales_pipeline(day_bounds(date_from, date_to), group_by)
        started = time.perf_counter()
        cursor = await self._collection.aggregate(pipeline)
        rows = await cursor.to_list(length=None)
        elapsed = (time.perf_counter() - started) * 1000

        reduced = SalesReducer().reduce(
            [SalesShardPartial("native", [to_partial(r) for r in rows])], group_by)
        plan = await self._explain(pipeline)
        split = plan.get("splitPipeline") or {}
        return SalesNativeAggregation(
            groups=reduced,
            elapsed_ms=elapsed,
            shards=sorted(plan.get("shards", {}).keys()),
            merger=plan.get("mergeType"),
            shards_part=[next(iter(stage)) for stage in split.get("shardsPart", []) or []],
            merger_part=[next(iter(stage)) for stage in split.get("mergerPart", []) or []],
        )
