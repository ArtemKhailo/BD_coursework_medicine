"""Вихідний порт: статистика продажів - map на кожній партиції і вбудована агрегація.

Адаптер: MongoDB (MongoSalesAnalyticsAdapter, колекція sales).
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date

from app.domain.entities.sales_stats import SalesNativeAggregation, SalesShardPartial
from app.domain.entities.shard_stats import ShardPartition


class SalesAnalytics(ABC):
    @abstractmethod
    async def partitions(self) -> list[ShardPartition]:
        """Які діапазони ключа колекції продажів лежать на якій шарді."""

    @abstractmethod
    async def map_partition(self, partition: ShardPartition, group_by: str,
                            date_from: date | None, date_to: date | None) -> SalesShardPartial:
        """map: часткові підсумки продажів за документами однієї партиції."""

    @abstractmethod
    async def aggregate(self, group_by: str, date_from: date | None,
                        date_to: date | None) -> SalesNativeAggregation:
        """Той самий запит одним aggregate (map і reduce виконує сама СУБД)."""
