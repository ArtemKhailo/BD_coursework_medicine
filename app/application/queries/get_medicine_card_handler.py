"""Читання картки препарату за ключем: Redis -> MongoDB.

Запит за _id mongos розсилає на всі шарди (_id не є початком ключа шардінгу), тому картка
кешується в Redis на CARD_TTL_SECONDS. Оновлення і видалення препарату видаляють ключ, тож
користувач одразу бачить свою зміну.
"""
from __future__ import annotations

import logging
from uuid import UUID

from app.application.dto.medicine import MedicineCard
from app.application.mappers import medicine_to_card
from app.application.ports.inbound.get_medicine_card import GetMedicineCard
from app.domain.errors import MedicineNotFoundError
from app.domain.ports.outbound import CacheStore, DocumentRepository

logger = logging.getLogger(__name__)

CARD_TTL_SECONDS = 60


def card_cache_key(medicine_id: UUID) -> str:
    return f"card:v1:{medicine_id}"


class GetMedicineCardHandler(GetMedicineCard):
    def __init__(self, documents: DocumentRepository, cache: CacheStore | None = None,
                 ttl_seconds: int = CARD_TTL_SECONDS) -> None:
        self._documents = documents
        self._cache = cache
        self._ttl = ttl_seconds

    async def handle(self, medicine_id: UUID) -> MedicineCard:
        key = card_cache_key(medicine_id)
        if self._cache is not None:
            try:
                cached = await self._cache.get(key)
                if cached:
                    return MedicineCard.model_validate_json(cached)
            except Exception:  # noqa: BLE001 - без Redis читаємо з MongoDB
                logger.debug("Кеш картки недоступний", exc_info=True)

        medicine = await self._documents.get_by_id(medicine_id)

        if medicine is None:
            raise MedicineNotFoundError(
                f"Medicine with ID {medicine_id} not found"
            )

        card = medicine_to_card(medicine)
        if self._cache is not None:
            try:
                await self._cache.set(key, card.model_dump_json(), self._ttl)
            except Exception:  # noqa: BLE001
                pass
        return card
