"""Адаптер DocumentRepository на ODM Beanie (етап 17).

Реалізує той самий порт, що й MongoDocumentAdapter, але через ODM: документи - це об'єкти
MedicineDocument, умови запитів - вирази над їхніми полями, а результати агрегацій
перетворюються на типізовані моделі. Обробники, контролери й домен не змінюються:
який адаптер використати, вирішує параметр mongo.repository у config.yaml.

Що лишилося на рівні драйвера і чому:
  * шардінг, індекси, explain - Beanie не має для них API (MongoDocumentAdapter);
  * зміна документа за ПОВНИМ ключем шардінгу: Document.set() оновлює за _id, а MongoDB
    дозволяє змінити поле ключа шардінгу лише тоді, коли фільтр містить увесь ключ;
  * агрегації ($unwind, $facet) передаються як конвеєр, ODM лише типізує результат.
"""
from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING, Any
from uuid import UUID

from beanie import init_beanie
from beanie.operators import In, RegEx, Set
from pymongo.errors import BulkWriteError, DuplicateKeyError

from app.domain.entities.catalog_facets import CatalogFacets, FacetCount
from app.domain.entities.medicine import Medicine
from app.domain.errors import ConcurrentModificationError, MedicineAlreadyExistsError
from app.domain.ports.outbound.document_repository import DocumentRepository
from app.infrastructure.persistence.mongo_document_adapter import (
    DUPLICATE_KEY, SIDE_EFFECT_PLACEHOLDERS, UPDATABLE_FIELDS,
)
from app.infrastructure.persistence.odm.medicine_document import (
    UNKNOWN_CLASS, CountRow, MedicineDocument,
)

if TYPE_CHECKING:
    from pymongo import AsyncMongoClient

logger = logging.getLogger(__name__)

EQUALITY_FILTERS = ("is_prescription", "in_stock", "therapeutic_class", "chemical_class")


class BeanieDocumentAdapter(DocumentRepository):
    def __init__(self, client: AsyncMongoClient, database: str = "medicine",
                 model: type[MedicineDocument] = MedicineDocument) -> None:
        self._db = client[database]
        self._model = model

    async def init(self) -> None:
        """Прив'язує ODM-модель до бази. Викликається один раз під час старту застосунку."""
        await init_beanie(database=self._db, document_models=[self._model], skip_indexes=True)
        logger.info("Beanie: модель %s прив'язана до %s.%s", self._model.__name__,
                    self._db.name, self._model.get_settings().name)

    # --- фільтри порту -> вирази ODM ---
    def conditions(self, filters: dict[str, Any]) -> list[Any]:
        m = self._model
        result: list[Any] = []
        for key, value in filters.items():
            if value is None:
                continue
            if key in EQUALITY_FILTERS:
                result.append(getattr(m, key) == value)
            elif key == "name":
                result.append(m.name == str(value).strip().lower())
            elif key == "name_prefix":
                prefix = str(value).strip().lower()
                if prefix:   # ^ без прапорця i - діапазон за індексом name
                    result.append(RegEx(m.name, "^" + re.escape(prefix)))
            elif key == "price_max":
                result.append(m.price <= float(value))
            elif key == "price_min":
                result.append(m.price >= float(value))
            else:
                raise ValueError(f"Невідомий фільтр: {key}")
        return result

    # --- Create ---
    async def create(self, medicine: Medicine) -> Medicine:
        try:
            await self._model.from_entity(medicine).insert()
        except DuplicateKeyError as exc:
            raise MedicineAlreadyExistsError(str(medicine.medicine_id)) from exc
        return medicine

    async def create_many(self, medicines: list[Medicine]) -> int:
        """insert_many(ordered=False); дублікати (код 11000) не вважаються збоєм."""
        if not medicines:
            return 0
        documents = [self._model.from_entity(m) for m in medicines]
        try:
            result = await self._model.insert_many(documents, ordered=False)
            return len(result.inserted_ids)
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", [])
            if any(e.get("code") != DUPLICATE_KEY for e in errors):
                raise
            return int(exc.details.get("nInserted", 0))

    # --- Read ---
    async def get_by_id(self, medicine_id: UUID) -> Medicine | None:
        doc = await self._model.get(str(medicine_id))
        return doc.to_entity() if doc else None

    async def by_ids(self, ids: list[UUID]) -> list[Medicine]:
        if not ids:
            return []
        keys = [str(i) for i in ids]
        found = {d.id: d for d in await self._model.find(In(self._model.id, keys)).to_list()}
        return [found[k].to_entity() for k in keys if k in found]

    async def find(self, filters: dict[str, Any], limit: int = 20, offset: int = 0) -> list[Medicine]:
        m = self._model
        docs = await (m.find(*self.conditions(filters))
                      .sort(+m.price, +m.id)
                      .skip(offset)
                      .limit(limit)
                      .to_list())
        return [d.to_entity() for d in docs]

    async def count(self, filters: dict[str, Any]) -> int:
        return await self._model.find(*self.conditions(filters)).count()

    async def top_side_effects(self, chemical_class: str, limit: int = 10) -> list[tuple[str, int]]:
        """Фільтр - вираз ODM, решта конвеєра - $unwind/$group; рядки результату типізовані."""
        m = self._model
        rows = await m.find(m.chemical_class == chemical_class).aggregate([
            {"$unwind": "$side_effects"},
            {"$match": {"side_effects": {"$nin": SIDE_EFFECT_PLACEHOLDERS}}},
            {"$group": {"_id": "$side_effects", "count": {"$sum": 1}}},
            {"$sort": {"count": -1, "_id": 1}},
            {"$limit": limit},
        ], projection_model=CountRow).to_list()
        return [(r.id, r.count) for r in rows]

    async def facets(self, therapeutic_class: str | None = None) -> CatalogFacets:
        m = self._model
        classes = await m.aggregate([
            {"$group": {"_id": "$therapeutic_class", "count": {"$sum": 1}}},
            {"$sort": {"count": -1, "_id": 1}},
        ], projection_model=CountRow).to_list()
        scope = m.find(m.therapeutic_class == therapeutic_class) if therapeutic_class else m.find()
        scoped_rows = await scope.aggregate([{"$facet": {
            "chemical": [
                {"$match": {"chemical_class": {"$nin": [None, ""]}}},
                {"$group": {"_id": "$chemical_class", "count": {"$sum": 1}}},
                {"$sort": {"count": -1, "_id": 1}},
            ],
            "price": [{"$group": {"_id": None, "min": {"$min": "$price"}, "max": {"$max": "$price"}}}],
        }}]).to_list()
        scoped = scoped_rows[0] if scoped_rows else {"chemical": [], "price": []}
        price = scoped["price"][0] if scoped["price"] else {}
        return CatalogFacets(
            therapeutic_classes=[FacetCount(r.id, r.count) for r in classes if r.id],
            chemical_classes=[FacetCount(str(r["_id"]), int(r["count"])) for r in scoped["chemical"]],
            price_min=price.get("min"),
            price_max=price.get("max"),
        )

    # --- Update / Delete ---
    async def update(self, medicine_id: UUID, changes: dict[str, Any],
                     expected_version: int | None = None) -> Medicine | None:
        unknown = set(changes) - UPDATABLE_FIELDS
        if unknown:
            raise ValueError(f"Ці поля не можна змінювати: {sorted(unknown)}")
        key = str(medicine_id)
        current = await self._model.get(key)               # запит на всі шарди (лише _id)
        if current is None:
            return None
        if expected_version is not None and expected_version != (current.version or 0):
            raise ConcurrentModificationError(key, expected_version, current.version or 0)

        updates = {k: v for k, v in changes.items() if v is not None}
        if "therapeutic_class" in updates:
            updates["therapeutic_class"] = str(updates["therapeutic_class"]).strip() or UNKNOWN_CLASS
        if "price" in updates:
            updates["price"] = float(updates["price"])
        new_class = updates.get("therapeutic_class", current.therapeutic_class)

        if updates:
            # Фільтр за повним ключем шардінгу: mongos адресує запис одному шарду, і MongoDB
            # дозволяє змінити therapeutic_class (документ може переїхати на інший шард).
            condition: dict[str, Any] = {"therapeutic_class": current.therapeutic_class, "medicine_id": key}
            if expected_version is not None:
                condition["version"] = expected_version if expected_version else {"$in": [0, None]}
            result = await self._model.find_one(condition).update(
                {"$set": updates, "$inc": {"version": 1}})
            matched = getattr(result, "matched_count", 1 if result else 0)
            if expected_version is not None and not matched:
                latest = await self._model.get(key)
                if latest is None:
                    return None
                raise ConcurrentModificationError(key, expected_version, latest.version or 0)
        doc = await self._model.find_one({"therapeutic_class": new_class, "medicine_id": key})
        return doc.to_entity() if doc else None

    async def delete(self, medicine_id: UUID) -> bool:
        result = await self._model.find(self._model.id == str(medicine_id)).delete()
        return bool(result and result.deleted_count == 1)
