"""CRUD Update: MongoDB (з перевіркою версії) -> Neo4j, якщо змінились зв'язки.

В Elasticsearch лежать лише назва й опис, які оновлення не змінює (назва - основа id),
тому індекс не переписується: ціни й класи в результатах пошуку беруться з MongoDB.
Кеш пошуку (60 с) і аналогів (5 хв) старіє сам за TTL.
"""
from __future__ import annotations

import logging
from uuid import UUID

from app.application.commands.sync import sync_stores
from app.application.dto.medicine import MedicineCard, MedicineUpdateDto
from app.application.mappers import medicine_to_card
from app.application.queries.get_medicine_card_handler import card_cache_key
from app.application.ports.inbound.update_medicine import UpdateMedicine
from app.domain.errors import MedicineNotFoundError
from app.domain.ports.outbound import CacheStore, DocumentRepository, GraphRepository, SearchIndex

logger = logging.getLogger(__name__)

GRAPH_FIELDS = {"uses", "side_effects", "substitutes", "therapeutic_class", "chemical_class", "price"}


class UpdateMedicineHandler(UpdateMedicine):
    def __init__(self, documents: DocumentRepository, search_index: SearchIndex | None,
                 cache: CacheStore | None, graph: GraphRepository | None = None) -> None:
        self._documents = documents
        self._search_index = search_index
        self._cache = cache
        self._graph = graph

    async def handle(self, medicine_id: UUID, dto: MedicineUpdateDto) -> MedicineCard:
        """Кидає MedicineNotFoundError, якщо препарату немає; ConcurrentModificationError,
        якщо expected_version не збігається з версією в базі (хтось змінив раніше)."""
        changes = dto.model_dump(exclude_unset=True, exclude={"expected_version"})
        medicine = await self._documents.update(medicine_id, changes, dto.expected_version)
        if medicine is None:
            raise MedicineNotFoundError(f"Medicine with ID {medicine_id} not found")
        logger.info("Оновлено препарат %s: %s, версія %d", medicine_id, ", ".join(changes) or "-",
                    medicine.version)

        actions = {}
        if self._graph is not None and GRAPH_FIELDS & set(changes):
            actions["Neo4j"] = lambda: self._graph.upsert_many([medicine])
        if self._cache is not None:
            actions["кеш картки"] = lambda: self._cache.delete(card_cache_key(medicine_id))
        card = medicine_to_card(medicine)
        card.warnings = await sync_stores("Оновлення", actions)
        return card
