"""CRUD препаратів: синхронізація сховищ, оптимістичне блокування (версія), коди відповідей."""
import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.application.commands import CreateMedicineHandler, DeleteMedicineHandler, UpdateMedicineHandler
from app.application.dto import MedicineCreateDto, MedicineUpdateDto
from app.domain.entities.medicine import Medicine
from app.domain.errors import ConcurrentModificationError, MedicineAlreadyExistsError, ValidationError
from app.domain.services.document_validator import DocumentValidator
from app.infrastructure.persistence.mongo_document_adapter import MongoDocumentAdapter
from app.presentation.rest.medicine_controller import MedicineController


class Repo:
    def __init__(self):
        self.items = {}

    async def create(self, m):
        if m.medicine_id in self.items:
            raise MedicineAlreadyExistsError(str(m.medicine_id))
        self.items[m.medicine_id] = m
        return m

    async def update(self, medicine_id, changes, expected_version=None):
        m = self.items.get(medicine_id)
        if m is None:
            return None
        if expected_version is not None and expected_version != m.version:
            raise ConcurrentModificationError(str(medicine_id), expected_version, m.version)
        for k, v in changes.items():
            if v is not None:
                setattr(m, k, v)
        m.version += 1
        return m

    async def delete(self, medicine_id):
        return self.items.pop(medicine_id, None) is not None


class Store:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    async def _do(self, name, *args):
        self.calls.append(name)
        if self.fail:
            raise ConnectionError("down")
        return 1

    async def index_many(self, docs):
        self.docs = docs
        return await self._do("index")

    async def delete(self, medicine_id):
        return await self._do("delete")

    async def upsert_many(self, meds):
        return await self._do("upsert")

    async def delete_medicine(self, medicine_id):
        return await self._do("delete")


def _create_dto(**kw):
    data = {"name": "Testomycin 500 Tablet", "manufacturer": "Lab", "price": 120, "therapeutic_class": "anti infectives",
            "uses": ["treatment of fever"], "side_effects": ["nausea"]}
    data.update(kw)
    return MedicineCreateDto(**data)


def test_create_writes_mongo_then_es_and_graph():
    repo, es, graph = Repo(), Store(), Store()
    card = asyncio.run(CreateMedicineHandler(repo, es, graph, DocumentValidator()).handle(_create_dto()))
    assert card.name == "testomycin 500 tablet" and card.version == 0 and card.warnings == []
    assert es.calls == ["index"] and graph.calls == ["upsert"]
    assert "fever" in es.docs[0].full_description          # опис складено з показань
    with pytest.raises(MedicineAlreadyExistsError):
        asyncio.run(CreateMedicineHandler(repo, es, graph, DocumentValidator()).handle(_create_dto()))


def test_create_rejects_invalid_and_reports_unsynced_store(monkeypatch):
    monkeypatch.setattr("app.application.commands.sync.RETRY_DELAY_SECONDS", 0)
    repo, es = Repo(), Store(fail=True)
    card = asyncio.run(CreateMedicineHandler(repo, es, None, DocumentValidator()).handle(_create_dto(name="x2")))
    assert len(repo.items) == 1 and es.calls == ["index", "index"]       # один повтор
    assert card.warnings and card.warnings[0].startswith("Elasticsearch")
    with pytest.raises(ValidationError):
        asyncio.run(CreateMedicineHandler(repo, es, None, DocumentValidator()).handle(_create_dto(name="  ")))


def test_update_uses_version_and_syncs_graph_only_for_relations():
    repo, graph = Repo(), Store()
    m = asyncio.run(repo.create(Medicine(uuid4(), 0, "a", "cardiac", False, False, "m", 100.0)))
    handler = UpdateMedicineHandler(repo, None, None, graph)
    card = asyncio.run(handler.handle(m.medicine_id, MedicineUpdateDto(in_stock=False, expected_version=0)))
    assert card.version == 1 and graph.calls == []
    card = asyncio.run(handler.handle(m.medicine_id, MedicineUpdateDto(side_effects=["rash"], expected_version=1)))
    assert card.version == 2 and graph.calls == ["upsert"]
    with pytest.raises(ConcurrentModificationError):               # застаріла версія з картки
        asyncio.run(handler.handle(m.medicine_id, MedicineUpdateDto(price=300, expected_version=1)))


def test_delete_removes_from_all_stores():
    repo, es, graph = Repo(), Store(), Store()
    m = asyncio.run(repo.create(Medicine(uuid4(), 0, "a", "cardiac", False, False, "m", 100.0)))
    handler = DeleteMedicineHandler(repo, es, graph, None)
    assert asyncio.run(handler.handle(m.medicine_id)) is True
    assert es.calls == ["delete"] and graph.calls == ["delete"]
    assert asyncio.run(handler.handle(m.medicine_id)) is False


class _Collection:
    """Імітація колекції MongoDB для перевірки умов update_one."""

    def __init__(self, doc):
        self.doc, self.conditions = doc, []

    async def find_one(self, query, projection=None):
        return dict(self.doc) if self.doc else None

    async def update_one(self, condition, update):
        self.conditions.append(condition)
        version = condition.get("version")
        current = self.doc.get("version", 0)
        ok = version is None or version == current or (isinstance(version, dict) and current in (0, None))
        if ok:
            self.doc.update(update["$set"])
            self.doc["version"] = current + update["$inc"]["version"]
        return SimpleNamespace(matched_count=int(ok))


def test_mongo_adapter_puts_version_into_condition():
    mid = uuid4()
    adapter = MongoDocumentAdapter.__new__(MongoDocumentAdapter)
    adapter._collection = _Collection({"_id": str(mid), "medicine_id": str(mid), "name": "a",
                                       "therapeutic_class": "cardiac", "price": 100.0})
    adapter._collection_name = "medicines"
    updated = asyncio.run(adapter.update(mid, {"price": 200}, expected_version=0))
    assert updated.version == 1 and adapter._collection.conditions[0]["version"] == {"$in": [0, None]}
    with pytest.raises(ConcurrentModificationError):
        asyncio.run(adapter.update(mid, {"price": 300}, expected_version=0))
    assert asyncio.run(adapter.update(mid, {"price": 300})).version == 2      # без версії - як раніше


def test_controller_maps_errors_to_status_codes():
    class Raise:
        def __init__(self, exc):
            self.exc = exc

        async def handle(self, *args):
            raise self.exc

    app = FastAPI()
    app.include_router(MedicineController(
        list_medicines=None, get_card=None,
        create_medicine=Raise(MedicineAlreadyExistsError("x")),
        update_medicine=Raise(ConcurrentModificationError("x", 1, 2)),
        delete_medicine=Raise(ValueError()),
    ).router)
    client = TestClient(app)
    assert client.post("/api/medicines", json={"name": "a", "manufacturer": "m", "price": 100}).status_code == 409
    response = client.patch(f"/api/medicines/{uuid4()}", json={"price": 100, "expected_version": 1})
    assert response.status_code == 409 and "версія 2" in response.json()["detail"]


def test_card_is_cached_and_invalidated_on_update():
    from app.application.queries import GetMedicineCardHandler
    from app.application.queries.get_medicine_card_handler import card_cache_key

    class Cache(dict):
        async def get(self, key):
            return dict.get(self, key)

        async def set(self, key, value, ttl_seconds=None):
            self[key] = value

        async def delete(self, key):
            self.pop(key, None)

    class CountingRepo(Repo):
        reads = 0

        async def get_by_id(self, medicine_id):
            CountingRepo.reads += 1
            return self.items.get(medicine_id)

    repo, cache = CountingRepo(), Cache()
    m = asyncio.run(repo.create(Medicine(uuid4(), 0, "a", "cardiac", False, False, "m", 100.0)))
    get = GetMedicineCardHandler(repo, cache)
    asyncio.run(get.handle(m.medicine_id))
    asyncio.run(get.handle(m.medicine_id))
    assert CountingRepo.reads == 1 and card_cache_key(m.medicine_id) in cache     # другий раз - з Redis
    asyncio.run(UpdateMedicineHandler(repo, None, cache).handle(m.medicine_id, MedicineUpdateDto(price=300)))
    assert card_cache_key(m.medicine_id) not in cache                              # зміну видно одразу
    assert asyncio.run(get.handle(m.medicine_id)).price == 300
