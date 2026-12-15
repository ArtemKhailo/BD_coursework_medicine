"""Neo4j: аналоги (обробник, кеш), побудова рядка для UNWIND, стан у «Стан системи»."""
import asyncio
from uuid import UUID, uuid4

from app.application.dto import AnalogueQuery
from app.application.queries import GetAnaloguesHandler
from app.domain.entities.medicine import Medicine
from app.domain.services.risk_catalog import scenario_for
from app.infrastructure.persistence.neo4j_graph_adapter import ANALOGUES, Neo4jGraphAdapter, entity_id


def _med(name, chemical="x", **kw):
    return Medicine(medicine_id=uuid4(), source_id=1, name=name, therapeutic_class="cardiac",
                    is_habit_forming=False, is_prescription=False, manufacturer="m", price=100.0,
                    chemical_class=chemical, **kw)


class Graph:
    def __init__(self, ids):
        self.ids, self.calls = ids, []

    async def find_analogues(self, medicine_id, depth=1, exclude_symptoms=None):
        self.calls.append((medicine_id, depth, exclude_symptoms))
        return self.ids


class Docs:
    def __init__(self, meds):
        self.meds = {m.medicine_id: m for m in meds}

    async def by_ids(self, ids):
        return [self.meds[i] for i in ids if i in self.meds]


class Cache:
    def __init__(self):
        self.data = {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ttl_seconds=None):
        self.data[key] = value


def test_analogues_keep_graph_order_and_skip_null_chemical_class():
    a, b, c = _med("a"), _med("b", chemical=None), _med("c")
    graph, cache = Graph([c.medicine_id, b.medicine_id, a.medicine_id]), Cache()
    handler = GetAnaloguesHandler(graph, Docs([a, b, c]), cache)
    query = AnalogueQuery(medicine_id=uuid4(), depth=2, exclude_symptoms=["Nausea"])
    first = asyncio.run(handler.handle(query))
    second = asyncio.run(handler.handle(query))
    assert [i.name for i in first] == ["c", "a"] == [i.name for i in second]
    assert len(graph.calls) == 1                      # другий раз - з кешу Redis
    assert list(cache.data)[0].endswith(":2:nausea")


def test_analogues_work_without_redis():
    class Broken(Cache):
        async def get(self, key):
            raise ConnectionError

        async def set(self, key, value, ttl_seconds=None):
            raise ConnectionError
    a = _med("a")
    result = asyncio.run(GetAnaloguesHandler(Graph([a.medicine_id]), Docs([a]), Broken())
                         .handle(AnalogueQuery(medicine_id=uuid4())))
    assert [i.name for i in result] == ["a"]


def test_upsert_row_matches_dataset_ids():
    m = _med("aspirin", uses=["Treatment of Fever", "treatment of fever"], side_effects=["nausea", "nausea"],
             substitutes=["aspirin", "disprin"])
    m.uses = ["treatment of fever"]
    row = Neo4jGraphAdapter._row(m)
    assert row["diseases"] == [{"id": entity_id("disease", "fever"), "name": "fever"}]
    assert row["symptoms"] == [{"id": entity_id("symptom", "nausea"), "name": "nausea"}]
    assert row["substitutes"] == ["disprin"]          # сам на себе не посилається
    UUID(row["diseases"][0]["id"])


def test_analogue_query_depth_and_exclusion():
    assert "*1..2" in ANALOGUES % 2 and "s.name IN $exclude" in ANALOGUES


def test_neo4j_has_recovery_plan():
    assert "load_neo4j" in scenario_for("neo4j", "graph").recovery
