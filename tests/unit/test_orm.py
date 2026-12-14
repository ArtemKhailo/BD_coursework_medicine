"""ODM Beanie (етап 17): мапінг, побудова запитів і вибір адаптера. Сервер MongoDB не потрібен."""
from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

pytest.importorskip("beanie")
from beanie import init_beanie  # noqa: E402
from pymongo import AsyncMongoClient  # noqa: E402

from app.domain.entities.medicine import Medicine  # noqa: E402
from app.domain.ports.outbound import DocumentRepository  # noqa: E402
from app.infrastructure.persistence.mongo_document_adapter import MongoDocumentAdapter  # noqa: E402
from app.infrastructure.persistence.odm import BeanieDocumentAdapter, MedicineDocument  # noqa: E402
from app.infrastructure.settings import Settings  # noqa: E402


@pytest.fixture
async def adapter():
    """Прив'язка моделі до бази без сервера: службові запити Beanie підмінено."""
    client = AsyncMongoClient("mongodb://127.0.0.1:1", connect=False)
    db = client["medicine_test"]
    db.command = AsyncMock(return_value={"version": "7.0.0", "versionArray": [7, 0, 0, 0]})
    db.list_collection_names = AsyncMock(return_value=[])
    await init_beanie(database=db, document_models=[MedicineDocument], skip_indexes=True)
    yield BeanieDocumentAdapter(client, "medicine_test")
    await client.close()


def medicine(**changes) -> Medicine:
    data = dict(medicine_id=uuid4(), source_id=7, name="paracetamol 500mg tablet",
                therapeutic_class="pain analgesics", is_habit_forming=False, is_prescription=False,
                manufacturer="Test Labs", price=42.5, chemical_class="anilide",
                uses=["fever"], side_effects=["nausea"], substitutes=["dolo 650"])
    data.update(changes)
    return Medicine(**data)


def flatten(query: dict) -> dict:
    """{$and: [{a: 1}, {price: {$lte: 9}}, {price: {$gte: 1}}]} -> {a: 1, price: {$lte: 9, $gte: 1}}."""
    result: dict = {}
    for part in query.get("$and", [query] if query else []):
        for key, value in part.items():
            if isinstance(value, dict) and isinstance(result.get(key), dict):
                result[key] = {**result[key], **value}
            else:
                result[key] = value
    return result


def test_adapter_implements_port():
    assert issubclass(BeanieDocumentAdapter, DocumentRepository)
    BeanieDocumentAdapter(AsyncMongoClient("mongodb://127.0.0.1:1", connect=False))


def test_entity_roundtrip_and_stored_document(adapter):
    from beanie.odm.utils.encoder import Encoder
    m = medicine()
    doc = MedicineDocument.from_entity(m)
    assert doc.to_entity() == m
    # ODM записує в MongoDB той самий документ, що й драйвер: дані сумісні в обидва боки
    assert Encoder().encode(doc) == MongoDocumentAdapter._to_document(m)


def test_empty_class_becomes_unknown():
    assert MedicineDocument.from_entity(medicine(therapeutic_class="  ")).therapeutic_class == "unknown"


def test_odm_document_is_validated():
    with pytest.raises(ValueError):
        MedicineDocument(id="x", medicine_id="x", name="n", therapeutic_class="c", price="дорого")


@pytest.mark.parametrize("filters", [
    {"is_prescription": True, "in_stock": True, "price_min": 10, "price_max": 300},
    {"therapeutic_class": "cardiac", "chemical_class": None},
    {"name_prefix": "Para", "price_max": 99.5},
    {"name": "  Paracetamol 500MG Tablet "},
    {},
])
def test_odm_query_matches_driver_query(adapter, filters):
    odm = MedicineDocument.find(*adapter.conditions(filters)).get_filter_query()
    assert flatten(odm) == MongoDocumentAdapter._build_filter(filters)


def test_unknown_filter_rejected(adapter):
    with pytest.raises(ValueError):
        adapter.conditions({"colour": "red"})


async def test_update_rejects_identifier_fields(adapter):
    with pytest.raises(ValueError):
        await adapter.update(uuid4(), {"name": "інша назва"})


async def test_create_many_empty_does_not_touch_db(adapter):
    assert await adapter.create_many([]) == 0


async def test_by_ids_keeps_requested_order(adapter, monkeypatch):
    a, b, c = medicine(name="a"), medicine(name="b"), medicine(name="c")
    docs = [MedicineDocument.from_entity(x) for x in (c, a)]          # сервер повертає довільно

    class Query:
        async def to_list(self):
            return docs

    monkeypatch.setattr(MedicineDocument, "find", classmethod(lambda cls, *args: Query()))
    result = await adapter.by_ids([a.medicine_id, b.medicine_id, c.medicine_id])
    assert [m.name for m in result] == ["a", "c"]                     # b немає, порядок збережено


@pytest.mark.parametrize("kind, expected", [("driver", MongoDocumentAdapter),
                                            ("ODM", BeanieDocumentAdapter)])
def test_container_selects_repository(kind, expected):
    from app.infrastructure.config.container import Container
    settings = Settings()
    settings.mongo.repository = kind
    assert isinstance(Container(settings).documents, expected)


def test_container_rejects_unknown_repository():
    from app.infrastructure.config.container import Container
    settings = Settings()
    settings.mongo.repository = "sqlalchemy"
    with pytest.raises(ValueError):
        Container(settings)
