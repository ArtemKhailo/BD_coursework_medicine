"""Статистика продажів: map паралельно на кожній шарді, reduce і finalize у застосунку.

Той самий запит виконується вбудованою агрегацією MongoDB для перевірки.
"""
from __future__ import annotations

import asyncio
import logging
import time

from app.application.dto.analytics import NativeAggregationDto
from app.application.dto.sales import (
    SalesPartialDto, SalesShardDto, SalesStatsDto, SalesStatsQuery, SalesStatsResult,
)
from app.application.ports.inbound.get_sales_stats import GetSalesStats
from app.domain.entities.sales_stats import SalesStats
from app.domain.entities.shard_stats import UNSHARDED
from app.domain.ports.outbound import SalesAnalytics
from app.domain.services.sales_reducer import SalesReducer

logger = logging.getLogger(__name__)


def _stats_dto(s: SalesStats) -> SalesStatsDto:
    return SalesStatsDto(
        key=s.key, orders=s.orders, units=s.units, revenue=round(s.revenue, 2),
        avg_check=round(s.avg_check, 2), avg_unit_price=round(s.avg_unit_price, 2),
        min_price=s.min_price, max_price=s.max_price,
        top_class=s.top_class, top_class_revenue=round(s.top_class_revenue, 2),
        shards=list(s.shards),
    )


class GetSalesStatsHandler(GetSalesStats):
    def __init__(self, analytics: SalesAnalytics, reducer: SalesReducer | None = None) -> None:
        self._analytics = analytics
        self._reducer = reducer or SalesReducer()

    async def handle(self, query: SalesStatsQuery) -> SalesStatsResult:
        started = time.perf_counter()
        partitions = await self._analytics.partitions()
        lookup_ms = (time.perf_counter() - started) * 1000

        # Етап 21: недоступна шарда не ламає весь запит - результат позначається як неповний.
        outcomes = await asyncio.gather(*(
            self._analytics.map_partition(p, query.group_by, query.date_from, query.date_to)
            for p in partitions
        ), return_exceptions=True)
        partials = [o for o in outcomes if not isinstance(o, BaseException)]
        unavailable = [p.shard for p, o in zip(partitions, outcomes) if isinstance(o, BaseException)]
        if not partials:
            raise next(o for o in outcomes if isinstance(o, BaseException))
        for shard, error in ((p.shard, o) for p, o in zip(partitions, outcomes) if isinstance(o, BaseException)):
            logger.warning("Шарда %s недоступна, статистика продажів неповна: %s", shard,
                           str(error).split(",")[0])
        map_ms = max((p.elapsed_ms for p in partials), default=0.0)
        for p in partials:
            logger.debug("map продажів %s: %d продажів, %d груп, %.1f мс", p.shard, p.orders,
                         len(p.groups), p.elapsed_ms)

        started = time.perf_counter()
        groups = self._reducer.reduce(list(partials), query.group_by)
        reduce_ms = (time.perf_counter() - started) * 1000

        native, matches = None, None
        if not unavailable:    # вбудована агрегація потребує всіх шард
            native = await self._analytics.aggregate(query.group_by, query.date_from, query.date_to)
            matches = self._reducer.same_result(groups, native.groups)
        logger.info("Статистика продажів (%s, %s - %s): %d продажів, %d груп, %d з %d шард, "
                    "map-reduce %.1f мс, %s", query.group_by, query.date_from or "...",
                    query.date_to or "...", sum(g.orders for g in groups), len(groups), len(partials),
                    len(partitions), lookup_ms + map_ms + reduce_ms,
                    "результати збігаються" if matches else "РІЗНЯТЬСЯ" if matches is False
                    else "без перевірки (неповний результат)")

        shards = []
        for p in partials:
            top = sorted(p.groups, key=lambda g: -g.revenue)[:5]
            shards.append(SalesShardDto(
                shard=p.shard, orders=p.orders, elapsed_ms=round(p.elapsed_ms, 1),
                targeted=p.targeted, groups=len(p.groups),
                top=[SalesPartialDto(key=g.key, sub_key=g.sub_key, orders=g.orders,
                                     units=g.units, revenue=round(g.revenue, 2)) for g in top],
            ))

        return SalesStatsResult(
            group_by=query.group_by,
            date_from=query.date_from,
            date_to=query.date_to,
            sharded=not (len(partitions) == 1 and partitions[0].shard == UNSHARDED),
            total_orders=sum(g.orders for g in groups),
            total_units=sum(g.units for g in groups),
            total_revenue=round(sum(g.revenue for g in groups), 2),
            map_reduce_ms=round(lookup_ms + map_ms + reduce_ms, 1),
            lookup_ms=round(lookup_ms, 1),
            map_ms=round(map_ms, 1),
            reduce_ms=round(reduce_ms, 2),
            matches_native=matches,
            groups=[_stats_dto(g) for g in groups],
            shards=shards,
            native=None if native is None else NativeAggregationDto(
                elapsed_ms=round(native.elapsed_ms, 1), shards=native.shards,
                merger=native.merger, shards_part=native.shards_part,
                merger_part=native.merger_part,
            ),
            complete=not unavailable,
            unavailable_shards=unavailable,
        )
