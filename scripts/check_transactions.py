"""Stage 18: isolated local storage experiments.
Run from project root: python scripts/check_stage18_transactions_v2.py
Requires local MongoDB mongos with at least two shards, Elasticsearch and Redis; existing project dependencies.
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4
import json
import time

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError, OperationFailure
from pymongo.read_concern import ReadConcern
from bson.min_key import MinKey
from pymongo.write_concern import WriteConcern
from elasticsearch import Elasticsearch, ConflictError
from redis import Redis


def parallel(a, b):
    with ThreadPoolExecutor(max_workers=2) as pool:
        fa, fb = pool.submit(a), pool.submit(b)
        return fa.result(timeout=40), fb.result(timeout=40)


def test_document(mid, price=100, cls="test"):
    return {"_id": mid, "medicine_id": mid, "therapeutic_class": cls,
            "name": "stage18oldtoken", "price": price, "version": 1}


def selector(mid, cls="test"):
    return {"_id": mid, "medicine_id": mid, "therapeutic_class": cls}


def main():
    suffix = uuid4().hex[:12]
    db_name = f"stage18_test_{suffix}"
    index = f"stage18-test-{suffix}"
    cache_key = f"stage18:test:{suffix}"
    mongo = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000,
                        socketTimeoutMS=20000, retryWrites=True)
    elastic = Elasticsearch("http://127.0.0.1:9200", request_timeout=15)
    redis = Redis.from_url("redis://127.0.0.1:6379/0", decode_responses=True,
                           socket_connect_timeout=3, socket_timeout=3)
    db_created = index_created = cache_created = False
    try:
        hello = mongo.admin.command("hello")
        if hello.get("msg") != "isdbgrid":
            raise RuntimeError("Expected mongos on port 27017; aborting before writes")
        elastic.info()
        assert redis.ping()
        print("Connected to local mongos, Elasticsearch, Redis")
        print("Mongo test database:", db_name)
        print("Elasticsearch test index:", index)
        print("Redis test key:", cache_key)
        db = mongo[db_name]
        # Create isolated sharded collection with the same shard-key structure.
        # Only the isolated namespace is split and moved below.
        mongo.admin.command("enableSharding", db_name)
        db_created = True
        db.create_collection("medicines")
        col = db.get_collection("medicines", write_concern=WriteConcern(w="majority", j=True, wtimeout=5000))
        col.create_index([("therapeutic_class", 1), ("medicine_id", 1)])
        mongo.admin.command("shardCollection", f"{db_name}.medicines",
                            key={"therapeutic_class": 1, "medicine_id": 1})

        shards = sorted(s["_id"] for s in mongo.admin.command("listShards")["shards"])
        print("Available shards:", shards)
        if len(shards) < 2:
            raise RuntimeError("At least two shards required for cross-shard tests")
        ns = f"{db_name}.medicines"
        primary = mongo.config.databases.find_one({"_id": db_name})["primary"]
        target = next(s for s in shards if s != primary)
        mongo.admin.command("split", ns, middle={"therapeutic_class": "ztest", "medicine_id": MinKey()})
        mongo.admin.command("moveChunk", ns, find={"therapeutic_class": "ztest", "medicine_id": "probe"}, to=target)

        def routed_shard(mid, cls):
            plan = col.find(selector(mid, cls)).explain()
            entries = plan["queryPlanner"]["winningPlan"]["shards"]
            assert len(entries) == 1
            return entries[0]["shardName"]

        left = routed_shard("probe", "test")
        right = routed_shard("probe", "ztest")
        print("Test ranges:", left, right)
        assert left != right

        print("\n[1] Repeated insert, same ID and shard key")
        col.insert_one(test_document("repeat"))
        try:
            col.insert_one(test_document("repeat", 150))
        except DuplicateKeyError as exc:
            print("Duplicate error code:", exc.code)
            assert exc.code == 11000
        else:
            raise AssertionError("Duplicate was accepted")
        count = col.count_documents(selector("repeat"))
        price = col.find_one(selector("repeat"))["price"]
        print(f"count={count}, price={price}")
        assert (count, price) == (1, 100)

        print("\n[2] Concurrent insert, same ID")
        gate = Barrier(2, timeout=10)
        def insert_same(price):
            gate.wait()
            try:
                col.insert_one(test_document("same", price))
                return "inserted"
            except DuplicateKeyError:
                return "duplicate"
        outcomes = parallel(lambda: insert_same(100), lambda: insert_same(150))
        count = col.count_documents(selector("same"))
        print("outcomes:", outcomes, "count:", count,
              "winning price:", col.find_one(selector("same"))["price"])
        assert sorted(outcomes) == ["duplicate", "inserted"] and count == 1

        print("\n[3] Concurrent insert, different IDs")
        gate = Barrier(2, timeout=10)
        def insert_distinct(mid, cls="test"):
            gate.wait()
            return col.insert_one(test_document(mid, cls=cls)).acknowledged
        outcomes = parallel(lambda: insert_distinct("different-a"), lambda: insert_distinct("different-b", "ztest"))
        count = col.count_documents({"_id": {"$in": ["different-a", "different-b"]}})
        print("acknowledged:", outcomes, "count:", count,
              "shards:", routed_shard("different-a", "test"), routed_shard("different-b", "ztest"))
        assert all(outcomes) and count == 2

        print("\n[4] Lost update: read then $set")
        col.insert_one(test_document("lost"))
        gate = Barrier(2, timeout=10)
        def read_set(delta):
            price = col.find_one(selector("lost"))["price"]
            gate.wait()  # ensure both workers read 100 before either writes
            return col.update_one(selector("lost"), {"$set": {"price": price + delta}}).modified_count
        outcomes = parallel(lambda: read_set(10), lambda: read_set(20))
        price = col.find_one(selector("lost"))["price"]
        print("modified:", outcomes, "actual price:", price, "expected if both applied: 130")
        assert outcomes == (1, 1) and price in (110, 120)

        print("\n[5] Atomic $inc")
        col.insert_one(test_document("inc"))
        gate = Barrier(2, timeout=10)
        def increment(delta):
            gate.wait()
            return col.update_one(selector("inc"), {"$inc": {"price": delta}}).modified_count
        outcomes = parallel(lambda: increment(10), lambda: increment(20))
        price = col.find_one(selector("inc"))["price"]
        print("modified:", outcomes, "price:", price)
        assert outcomes == (1, 1) and price == 130

        print("\n[6] Optimistic concurrency control: version")
        col.insert_one(test_document("occ"))
        gate = Barrier(2, timeout=10)
        def compare_set(price):
            gate.wait()
            return col.update_one({**selector("occ"), "version": 1},
                                  {"$set": {"price": price}, "$inc": {"version": 1}}).matched_count
        outcomes = parallel(lambda: compare_set(110), lambda: compare_set(120))
        doc = col.find_one(selector("occ"))
        print("matched:", outcomes, "price:", doc["price"], "version:", doc["version"])
        assert sorted(outcomes) == [0, 1] and doc["version"] == 2

        print("\n[7] Multi-document MongoDB transaction: abort and commit")
        col.insert_many([test_document("tx-a"), test_document("tx-b", cls="ztest")])
        print("Transaction shards:", routed_shard("tx-a", "test"), routed_shard("tx-b", "ztest"))
        with mongo.start_session() as session:
            session.start_transaction(read_concern=ReadConcern("snapshot"), write_concern=WriteConcern(w="majority", j=True))
            col.update_one(selector("tx-a"), {"$set": {"price": 150}}, session=session)
            col.update_one(selector("tx-b", "ztest"), {"$set": {"price": 150}}, session=session)
            session.abort_transaction()
        prices = [col.find_one(selector(mid, cls))["price"] for mid, cls in (("tx-a", "test"), ("tx-b", "ztest"))]
        print("after abort:", prices)
        assert prices == [100, 100]
        with mongo.start_session() as session:
            with session.start_transaction(read_concern=ReadConcern("snapshot"), write_concern=WriteConcern(w="majority", j=True)):
                col.update_one(selector("tx-a"), {"$set": {"price": 150}}, session=session)
                col.update_one(selector("tx-b", "ztest"), {"$set": {"price": 150}}, session=session)
        prices = [col.find_one(selector(mid, cls))["price"] for mid, cls in (("tx-a", "test"), ("tx-b", "ztest"))]
        print("after commit:", prices)
        assert prices == [150, 150]

        print("\n[8] Elasticsearch projection: lag, repeated ID and refresh")
        elastic.indices.create(index=index, mappings={"dynamic": "strict", "properties": {
            "medicine_id": {"type": "keyword"}, "name": {"type": "text", "analyzer": "standard"},
            "full_description": {"type": "text", "analyzer": "standard"}}},
            settings={"number_of_shards": 1, "number_of_replicas": 0})
        index_created = True
        col.insert_one(test_document("projection"))
        def projection(name):
            return {"medicine_id": "projection", "name": name, "full_description": name}
        def hits(name):
            return elastic.count(index=index, query={"match": {"name": name}})["count"]
        elastic.index(index=index, id="projection", document=projection("stage18oldtoken"), refresh="wait_for")
        col.update_one(selector("projection"), {"$set": {"name": "stage18newtoken"}})
        before = (hits("stage18oldtoken"), hits("stage18newtoken"))
        print("before synchronisation: old/new matches:", before)
        assert before == (1, 0)
        elastic.index(index=index, id="projection", document=projection("stage18newtoken"), refresh="wait_for")
        elastic.index(index=index, id="projection", document=projection("stage18newtoken"), refresh="wait_for")
        after = (hits("stage18oldtoken"), hits("stage18newtoken"))
        count = elastic.count(index=index)["count"]
        print("after synchronisation: old/new matches:", after, "count:", count)
        assert after == (0, 1) and count == 1

        print("\n[9] Elasticsearch optimistic concurrency control")
        state = elastic.get(index=index, id="projection")
        gate = Barrier(2, timeout=10)
        def update_elastic(name):
            gate.wait()
            try:
                elastic.index(index=index, id="projection", document=projection(name),
                              if_seq_no=state["_seq_no"], if_primary_term=state["_primary_term"],
                              refresh="wait_for")
                return "updated"
            except ConflictError:
                return "conflict"
        outcomes = parallel(lambda: update_elastic("stage18a"), lambda: update_elastic("stage18b"))
        print("outcomes:", outcomes)
        assert sorted(outcomes) == ["conflict", "updated"]

        print("\n[10] Redis Cache-Aside: stale data, TTL, explicit invalidation")
        col.insert_one(test_document("cache"))
        cache_created = True
        def cache_aside(ttl):
            cached = redis.get(cache_key)
            if cached is not None:
                return json.loads(cached)["price"], True
            price = col.find_one(selector("cache"))["price"]
            redis.set(cache_key, json.dumps({"price": price}), ex=ttl)
            return price, False
        # Shortened TTL for demonstration, not a change to production TTL=60s.
        first = cache_aside(5)
        col.update_one(selector("cache"), {"$set": {"price": 150}})
        stale = cache_aside(5)
        print("first:", first, "after MongoDB update:", stale, "TTL:", redis.ttl(cache_key))
        assert first == (100, False) and stale == (100, True)
        deadline = time.monotonic() + 8
        while redis.exists(cache_key) and time.monotonic() < deadline:
            time.sleep(0.1)
        fresh = cache_aside(60)
        print("after expiration:", fresh)
        assert fresh == (150, False)
        col.update_one(selector("cache"), {"$set": {"price": 200}})
        stale = cache_aside(60)
        redis.delete(cache_key)  # known isolated query key only
        fresh = cache_aside(60)
        print("before DEL:", stale, "after DEL:", fresh)
        assert stale == (150, True) and fresh == (200, False)
        print("\n[11] Same _id, different shard keys on different shards")
        col.insert_one(test_document("global-id", cls="test"))
        col.insert_one(test_document("global-id", cls="ztest"))
        count = col.count_documents({"_id": "global-id"})
        print("shards:", routed_shard("global-id", "test"),
              routed_shard("global-id", "ztest"), "count:", count)
        assert count == 2

        print("\n[12] Conflicting transactions and controlled retry")
        col.insert_many([test_document("conflict-a"), test_document("conflict-b")])
        gate = Barrier(2, timeout=10)
        def conflicting(first, second):
            with mongo.start_session() as session:
                try:
                    with session.start_transaction(
                        read_concern=ReadConcern("snapshot"),
                        write_concern=WriteConcern(w="majority", j=True),
                    ):
                        col.update_one(selector(first), {"$inc": {"price": 1}}, session=session)
                        gate.wait()
                        col.update_one(selector(second), {"$inc": {"price": 1}}, session=session)
                    return "committed"
                except OperationFailure as exc:
                    if exc.has_error_label("TransientTransactionError"):
                        return f"aborted:{exc.code}"
                    raise
        outcomes = parallel(lambda: conflicting("conflict-a", "conflict-b"),
                            lambda: conflicting("conflict-b", "conflict-a"))
        print("initial outcomes:", outcomes)
        assert any(o.startswith("aborted:") for o in outcomes)
        committed = outcomes.count("committed")
        prices = [col.find_one(selector(mid))["price"] for mid in ("conflict-a", "conflict-b")]
        print("after conflict:", prices)
        assert prices == [100 + committed] * 2
        # Retry only transactions explicitly aborted, in the same resource order.
        for outcome in outcomes:
            if outcome.startswith("aborted:"):
                with mongo.start_session() as session:
                    def apply(session):
                        for mid in ("conflict-a", "conflict-b"):
                            col.update_one(selector(mid), {"$inc": {"price": 1}}, session=session)
                    session.with_transaction(apply, read_concern=ReadConcern("snapshot"),
                                             write_concern=WriteConcern(w="majority", j=True))
        prices = [col.find_one(selector(mid))["price"] for mid in ("conflict-a", "conflict-b")]
        print("after controlled retry:", prices)
        assert prices == [102, 102]

        print("\n[13] Historical sale values and atomic record")
        from datetime import datetime, timezone
        sales = db.sales
        sales.insert_one({"_id": "sale-1", "medicine_id": "cache", "sold_at": datetime.now(timezone.utc),
                          "quantity": 2, "price": 200, "total": 400, "name": "test", "manufacturer": "test"})
        col.update_one(selector("cache"), {"$set": {"price": 250}})
        sale = sales.find_one({"_id": "sale-1"})
        print("catalog price:", col.find_one(selector("cache"))["price"],
              "sale price:", sale["price"], "sale total:", sale["total"])
        assert sale["price"] == 200 and sale["total"] == 400
        print("\nALL 13 STORAGE EXPERIMENTS PASSED")
    finally:
        # Only resources generated for this specific run are removed.
        for name, cleanup in [
            ("Redis test key", lambda: redis.delete(cache_key) if cache_created else None),
            ("Elasticsearch test index", lambda: elastic.indices.delete(index=index) if index_created else None),
            ("MongoDB test database", lambda: mongo.drop_database(db_name) if db_created else None),
        ]:
            try:
                cleanup()
            except Exception as exc:
                print(f"Cleanup warning ({name}): {exc}")
        redis.close()
        elastic.close()
        mongo.close()


if __name__ == "__main__":
    main()