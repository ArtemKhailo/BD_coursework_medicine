"""CRUD Create: валідація -> MongoDB -> Elasticsearch + Neo4j (паралельно)."""
from __future__ import annotations

import logging

from app.application.commands.sync import sync_stores
from app.application.dto.medicine import MedicineCard, MedicineCreateDto
from app.application.mappers import create_dto_to_medicine, medicine_to_card
from app.application.ports.inbound.create_medicine import CreateMedicine
from app.domain.entities.medicine import Medicine
from app.domain.entities.search_document import SearchDocument
from app.domain.ports.outbound import DocumentRepository, GraphRepository, SearchIndex
from app.domain.services.document_validator import DocumentValidator

logger = logging.getLogger(__name__)


def search_text(medicine: Medicine, description: str = "") -> str:
    """Текст для повнотекстового пошуку, якщо опис не передано: назва, показання, побічні ефекти."""
    if description.strip():
        return description.strip()
    parts = [medicine.name]
    if medicine.uses:
        parts.append("Uses: " + ", ".join(medicine.uses))
    if medicine.side_effects:
        parts.append("Side effects: " + ", ".join(medicine.side_effects))
    return ". ".join(parts)


class CreateMedicineHandler(CreateMedicine):
    def __init__(self, documents: DocumentRepository, search_index: SearchIndex | None,
                 graph: GraphRepository | None, validator: DocumentValidator) -> None:
        self._documents = documents
        self._search_index = search_index
        self._graph = graph
        self._validator = validator

    async def handle(self, dto: MedicineCreateDto) -> MedicineCard:
        """ValidationError -> 422, MedicineAlreadyExistsError (та сама назва) -> 409."""
        medicine = create_dto_to_medicine(dto)
        self._validator.ensure_valid(medicine)
        await self._documents.create(medicine)
        logger.info("Створено препарат %s (%s)", medicine.name, medicine.medicine_id)

        actions = {}
        if self._search_index is not None:
            document = SearchDocument(medicine.medicine_id, medicine.name, search_text(medicine, dto.full_description))
            actions["Elasticsearch"] = lambda: self._search_index.index_many([document])
        if self._graph is not None:
            actions["Neo4j"] = lambda: self._graph.upsert_many([medicine])
        card = medicine_to_card(medicine)
        card.warnings = await sync_stores("Створення", actions)
        return card
