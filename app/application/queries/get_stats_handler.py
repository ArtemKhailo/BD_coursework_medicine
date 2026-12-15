"""Знімок статистики для UI: цільова швидкість (Redis), лічильники запису і журнал
пошуку (MongoDB), стан генератора і фонового читача (пам'ять процесу).

Фактична швидкість запису рахується за даними БД: різниця суми ingest_log між двома
знімками, поділена на час між ними. Так UI показує те, що справді збережено, а не те,
що генератор лише відправив у чергу.
"""
from __future__ import annotations

import asyncio
import logging
import time

from app.application.constants import RATE_KEY
from app.application.dto.monitoring import SearchLogDto, StatsDto
from app.application.ports.inbound.control_load import ControlLoad
from app.application.ports.inbound.get_stats import GetStats
from app.domain.ports.outbound import CacheStore, LoadTarget, MetricsSink

logger = logging.getLogger(__name__)

DEFAULT_RATE = 100
RECENT_LIMIT = 10
HIT_RATIO_WINDOW = 200
MIN_SAMPLE_SECONDS = 0.8


class GetStatsHandler(GetStats):
    def __init__(self, metrics: MetricsSink, cache: CacheStore,
                 target: LoadTarget | None = None, load: ControlLoad | None = None) -> None:
        self._metrics = metrics
        self._cache = cache
        self._target = target
        self._load = load
        self._last_sample: tuple[float, int] | None = None
        self._write_per_sec = 0.0

    async def _rate(self) -> int:
        value = await self._cache.get(RATE_KEY)
        return int(value) if value else DEFAULT_RATE

    async def _stored(self) -> int:
        return await self._target.count() if self._target is not None else 0

    def _update_speed(self, total: int) -> float:
        now = time.monotonic()
        if self._last_sample is None:
            self._last_sample = (now, total)
            return 0.0
        then, previous = self._last_sample
        if now - then >= MIN_SAMPLE_SECONDS:
            self._write_per_sec = max(0.0, (total - previous) / (now - then))
            self._last_sample = (now, total)
        return self._write_per_sec

    async def handle(self) -> StatsDto:
        names = ("rate", "total", "stored", "recent", "searches")
        results = await asyncio.gather(
            self._rate(), self._metrics.total_ingested(), self._stored(),
            self._metrics.recent_queries(HIT_RATIO_WINDOW), self._metrics.count_queries(),
            return_exceptions=True,
        )
        values, errors = {}, []
        for name, result in zip(names, results):
            if isinstance(result, Exception):
                errors.append(f"{name}: {type(result).__name__}")
                values[name] = None
            else:
                values[name] = result
        if errors:
            logger.debug("Статистика неповна: %s", ", ".join(errors))

        total = values["total"] or 0
        recent = values["recent"] or []
        hits = sum(1 for entry in recent if entry.cache_hit)
        return StatsDto(
            current_rate=values["rate"] or DEFAULT_RATE,
            total_ingested=total,
            stored=values["stored"] or 0,
            write_per_sec=round(self._update_speed(total), 1) if values["total"] is not None else 0.0,
            total_searches=values["searches"] or 0,
            cache_hit_ratio=round(hits / len(recent), 3) if recent else 0.0,
            recent_queries=[
                SearchLogDto(query_id=e.query_id, raw_query=e.raw_query, status=e.status,
                             cache_hit=e.cache_hit, latency_ms=e.latency_ms, created_at=e.created_at)
                for e in recent[:RECENT_LIMIT]
            ],
            load=self._load.state() if self._load is not None else None,
            errors=errors,
        )
