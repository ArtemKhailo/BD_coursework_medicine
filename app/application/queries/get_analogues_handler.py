"""Аналоги препарату: кеш -> Neo4j (id) -> MongoDB (дані для відображення).

Граф відповідає на питання «хто з ким пов'язаний» (обхід ребер МАЄ_АНАЛОГ і перевірка
ВИКЛИКАЄ), а MongoDB - «що показати» (назва, клас, ціна). Результат кешується в Redis.
"""
from __future__ import annotations

import json
import logging

from app.application.dto.analogue import AnalogueDto, AnalogueQuery
from app.application.ports.inbound.get_analogues import GetAnalogues
from app.domain.ports.outbound import CacheStore, DocumentRepository, GraphRepository

logger = logging.getLogger(__name__)

CACHE_TTL_SECONDS = 300
CACHE_PREFIX = "analogues:v1"


class GetAnaloguesHandler(GetAnalogues):
    def __init__(self, graph: GraphRepository, documents: DocumentRepository,
                 cache: CacheStore | None = None, ttl_seconds: int = CACHE_TTL_SECONDS) -> None:
        self._graph = graph
        self._documents = documents  # потрібен, щоб отримати name/price за id із графа
        self._cache = cache
        self._ttl = ttl_seconds

    @staticmethod
    def cache_key(query: AnalogueQuery) -> str:
        excluded = ",".join(sorted({s.strip().lower() for s in query.exclude_symptoms if s.strip()}))
        return f"{CACHE_PREFIX}:{query.medicine_id}:{query.depth}:{excluded}"

    async def _cached(self, key: str) -> list[AnalogueDto] | None:
        if self._cache is None:
            return None
        try:
            raw = await self._cache.get(key)
        except Exception:  # noqa: BLE001 - без Redis працюємо без кешу
            return None
        return [AnalogueDto.model_validate(item) for item in json.loads(raw)] if raw else None

    async def _store(self, key: str, items: list[AnalogueDto]) -> None:
        if self._cache is None:
            return
        try:
            await self._cache.set(key, json.dumps([i.model_dump(mode="json") for i in items]), self._ttl)
        except Exception:  # noqa: BLE001
            pass

    async def handle(self, query: AnalogueQuery) -> list[AnalogueDto]:
        """Препарати з chemical_class = null не показуються в «Рекомендованих аналогах» (п. 2.5)."""
        key = self.cache_key(query)
        cached = await self._cached(key)
        if cached is not None:
            logger.debug("Аналоги %s: HIT", query.medicine_id)
            return cached
        ids = await self._graph.find_analogues(query.medicine_id, query.depth, query.exclude_symptoms)
        medicines = {m.medicine_id: m for m in await self._documents.by_ids(ids)} if ids else {}
        items = [
            AnalogueDto(medicine_id=m.medicine_id, name=m.name, therapeutic_class=m.therapeutic_class,
                        price=m.price)
            for m in (medicines.get(i) for i in ids)
            if m is not None and m.chemical_class
        ]
        logger.info("Аналоги %s (глибина %d, без %s): у графі %d, показано %d", query.medicine_id,
                    query.depth, ",".join(query.exclude_symptoms) or "-", len(ids), len(items))
        await self._store(key, items)
        return items
