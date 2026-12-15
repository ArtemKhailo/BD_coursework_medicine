"""Stage 18: test the actual DocumentRepository through Container.
Run from repo root: python scripts/check_stage18_adapters.py driver
Then run separately: python scripts/check_stage18_adapters.py odm
"""
import argparse
import asyncio
import os
import sys
from pathlib import Path
from uuid import UUID, uuid4, uuid5

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pymongo import AsyncMongoClient


async def main(mode):
    suffix = uuid4().hex
    db_name = f"stage18_adapter_{suffix}"
    uri = "mongodb://127.0.0.1:27017"
    # Set isolated database and local URLs before loading project settings.
    os.environ.update(MONGO_URI=uri, MONGO_DATABASE=db_name,
                      MONGO_REPOSITORY=mode, ELASTIC_URL="http://127.0.0.1:9200",
                      REDIS_URL="redis://127.0.0.1:6379/0",
                      LOG_FILE="")
    from app.infrastructure.settings import load_settings
    from app.infrastructure.config.container import Container
    from app.domain.entities.medicine import Medicine
    from app.domain.errors import MedicineAlreadyExistsError

    settings = load_settings()
    assert settings.mongo.database == db_name and settings.mongo.uri == uri
    assert settings.mongo.repository == mode
    # Do not append test activity to the real application log or select its index.
    settings.elastic.index = f"stage18-adapter-{suffix}"
    assert settings.logging.file == ""
    admin_client = AsyncMongoClient(uri, serverSelectionTimeoutMS=5000,
                                    socketTimeoutMS=20000)
    created = False
    container = None
    namespace = UUID("12345678-1234-5678-1234-567812345678")

    def entity(label, price=100.0):
        name = f"stage18-{suffix}-{label}"
        return Medicine(medicine_id=uuid5(namespace, name), source_id=0,
                        name=name, therapeutic_class="test", is_habit_forming=False,
                        is_prescription=False, manufacturer="test", price=price)

    try:
        hello = await admin_client.admin.command("hello")
        if hello.get("msg") != "isdbgrid":
            raise RuntimeError("Expected local mongos, not a standalone database")
        print("MongoDB test database:", db_name)
        await admin_client.admin.command("enableSharding", db_name)
        created = True
        db = admin_client[db_name]
        await db.create_collection("medicines")
        col = db.medicines
        await col.create_index([("therapeutic_class", 1), ("medicine_id", 1)])
        await admin_client.admin.command("shardCollection", f"{db_name}.medicines",
                                         key={"therapeutic_class": 1, "medicine_id": 1})
        container = Container(settings)
        await container.start()

        if container._init_task is not None:
            raise RuntimeError("ODM initialization failed; check the preceding log")
        repo = container.documents
        expected = {"driver": "MongoDocumentAdapter", "odm": "BeanieDocumentAdapter"}[mode]
        print("Adapter:", type(repo).__name__)
        assert type(repo).__name__ == expected

        print("\n[A1] Repeat bulk insertion, changed payload")
        a = entity("repeat")
        b = entity("repeat", 150.0)
        first = await repo.create_many([a])
        second = await repo.create_many([b])
        current = await repo.get_by_id(a.medicine_id)
        print("new documents:", first, second, "price:", current.price)
        assert (first, second, current.price) == (1, 0, 100.0)

        print("\n[A2] Concurrent creation, same ID")
        barrier = asyncio.Barrier(2)
        async def create_same(price):
            await asyncio.wait_for(barrier.wait(), timeout=10)
            try:
                await repo.create(entity("same", price))
                return "inserted"
            except MedicineAlreadyExistsError:
                return "duplicate"
        result = await asyncio.gather(create_same(100), create_same(150))
        count = await col.count_documents({"_id": str(entity("same").medicine_id)})
        print("outcomes:", result, "count:", count)
        assert sorted(result) == ["duplicate", "inserted"] and count == 1

        print("\n[A3] Concurrent creation, different IDs")
        barrier = asyncio.Barrier(2)
        async def create_distinct(label):
            await asyncio.wait_for(barrier.wait(), timeout=10)
            return await repo.create(entity(label))
        result = await asyncio.gather(create_distinct("a"), create_distinct("b"))
        count = await col.count_documents({"_id": {"$in": [str(entity(x).medicine_id) for x in ("a", "b")]}})
        print("count:", count)
        assert len(result) == count == 2
        assert {r.medicine_id for r in result} == {entity("a").medicine_id, entity("b").medicine_id}

        print("\n[A4] Concurrent read/modify/update through actual adapter")
        a = entity("lost")
        await repo.create(a)
        barrier = asyncio.Barrier(2)
        async def read_update(delta):
            current = await repo.get_by_id(a.medicine_id)
            await asyncio.wait_for(barrier.wait(), timeout=10)
            return await repo.update(a.medicine_id, {"price": current.price + delta})
        results = await asyncio.gather(read_update(10), read_update(20))
        final = await repo.get_by_id(a.medicine_id)
        print("final price:", final.price, "expected if both increments applied: 130")
        assert all(r is not None for r in results)
        assert final.price in (110.0, 120.0)
        print("\nALL 4 ADAPTER EXPERIMENTS PASSED:", expected)
    finally:
        try:
            if container is not None:
                await container.close()
        finally:
            try:
                if created:
                    await admin_client.drop_database(db_name)
            finally:
                await admin_client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("driver", "odm"))
    asyncio.run(main(parser.parse_args().mode))

