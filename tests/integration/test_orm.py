"""Контрактні тести DocumentRepository для двох реалізацій: PyMongo-драйвер і ODM Beanie.

Однаковий набір перевірок проганяється для обох адаптерів на шардованій колекції бази
medicine_test. Потребують запущеного кластера; без нього тести пропускаються.

Запуск:  python -m pytest tests/integration/test_orm.py -v
"""
from __future__ import annotations

import os
from uuid import uuid4

import pytest

pytest.importorskip("beanie")
from pymongo import AsyncMongoClient  # noqa: E402

from app.domain.entities.medicine import Medicine  # noqa: E402
from app.domain.errors import MedicineAlreadyExistsError  # noqa: E402
from app.infrastructure.persistence.mongo_document_adapter import MongoDocumentAdapter  # noqa: E402
from app.infrastructure.persistence.odm import BeanieDocumentAdapter  # noqa: E402

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
TEST_DB = "medicine_test"


@pytest.fixture
async def client():
    client = AsyncMongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
    try:
        await client.admin.command("ping")
    except Exception as exc:  # noqa: BLE001
        await client.close()
        pytest.skip(f"MongoDB недоступна ({MONGO_URI}): {exc}")
    driver = MongoDocumentAdapter(client, TEST_DB)
    await driver.ensure_sharding()
    await driver.ensure_indexes()
    yield client
    await client.close()


@pytest.fixture(params=["driver", "odm"])
async def repo(request, client):
    if request.param == "driver":
        return MongoDocumentAdapter(client, TEST_DB)
    adapter = BeanieDocumentAdapter(client, TEST_DB)
    await adapter.init()
    return adapter


@pytest.fixture
async def marker(client):
    value = f"orm-marker-{uuid4().hex[:12]}"
    yield value
    await client[TEST_DB]["medicines"].delete_many({"name": {"$regex": f"^{value}"}})


def make(marker: str, suffix: str = "", **changes) -> Medicine:
    data = dict(medicine_id=uuid4(), source_id=0, name=f"{marker}{suffix}",
                therapeutic_class="cardiac", is_habit_forming=False, is_prescription=False,
                manufacturer="Test Labs", price=100.0, side_effects=["nausea"])
    data.update(changes)
    return Medicine(**data)


async def test_create_read_find_count(repo, marker):
    a, b = make(marker, "-a", price=50.0), make(marker, "-b", price=150.0)
    await repo.create(a)
    assert await repo.create_many([b]) == 1
    assert await repo.get_by_id(a.medicine_id) == a
    assert [m.name for m in await repo.by_ids([b.medicine_id, a.medicine_id])] == [b.name, a.name]
    cheap = await repo.find({"name_prefix": marker, "price_max": 100}, limit=10)
    assert [m.medicine_id for m in cheap] == [a.medicine_id]
    assert await repo.count({"name_prefix": marker}) == 2


async def test_duplicates(repo, marker):
    m = make(marker)
    await repo.create(m)
    with pytest.raises(MedicineAlreadyExistsError):
        await repo.create(m)
    assert await repo.create_many([m]) == 0          # повторний пакет нічого не дублює


async def test_update_shard_key_and_delete(repo, marker):
    m = make(marker)
    await repo.create(m)
    updated = await repo.update(m.medicine_id, {"therapeutic_class": "neuro cns", "price": 75})
    assert updated.therapeutic_class == "neuro cns" and updated.price == 75.0
    assert (await repo.get_by_id(m.medicine_id)).therapeutic_class == "neuro cns"
    assert await repo.delete(m.medicine_id) is True
    assert await repo.get_by_id(m.medicine_id) is None
    assert await repo.update(m.medicine_id, {"price": 1}) is None


async def test_negative_search_is_empty(repo):
    assert await repo.find({"name": f"missing-{uuid4().hex}"}) == []


async def test_both_adapters_return_same_data(client, marker):
    driver = MongoDocumentAdapter(client, TEST_DB)
    odm = BeanieDocumentAdapter(client, TEST_DB)
    await odm.init()
    await driver.create_many([make(marker, f"-{i}", price=10.0 * i, chemical_class=marker)
                              for i in range(1, 6)])
    filters = {"name_prefix": marker, "price_min": 20, "price_max": 40}
    assert await driver.find(filters) == await odm.find(filters)
    assert await driver.top_side_effects(marker) == await odm.top_side_effects(marker)
    assert await driver.facets("cardiac") == await odm.facets("cardiac")
