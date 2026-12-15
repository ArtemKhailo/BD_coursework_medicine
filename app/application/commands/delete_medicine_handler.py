"""CRUD Delete: видалення з MongoDB, потім з Elasticsearch і Neo4j (паралельно)."""
from __future__ import annotations

import logging
from uuid import UUID

from app.application.commands.sync import sync_stores
from app.application.queries.get_medicine_card_handler import card_cache_key
from app.application.ports.inbound.delete_medicine import DeleteMedicine
from app.domain.ports.outbound import CacheStore, DocumentRepository, GraphRepository, SearchIndex

logger = logging.getLogger(__name__)


class DeleteMedicineHandler(DeleteMedicine):
    def __init__(self, documents: DocumentRepository, search_index: SearchIndex | None,
                 graph: GraphRepository | None, cache: CacheStore | None) -> None:
        self._documents = documents
        self._search_index = search_index
        self._graph = graph
        self._cache = cache

    async def handle(self, medicine_id: UUID) -> bool:
        """False - препарату немає. Пошук не покаже видалений препарат і до оновлення індексу:
        SearchMedicinesHandler пропускає id, яких уже немає в MongoDB."""
        if not await self._documents.delete(medicine_id):
            return False
        logger.info("Видалено препарат %s", medicine_id)
        actions = {}
        if self._search_index is not None:
            actions["Elasticsearch"] = lambda: self._search_index.delete(medicine_id)
        if self._graph is not None:
            actions["Neo4j"] = lambda: self._graph.delete_medicine(medicine_id)
        if self._cache is not None:
            actions["кеш картки"] = lambda: self._cache.delete(card_cache_key(medicine_id))
        await sync_stores("Видалення", actions)
        return True
