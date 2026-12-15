"""Адаптер Neo4j для GraphRepository (Cypher; ребра ЛІКУЄ, ВИКЛИКАЄ, МАЄ_АНАЛОГ).

Граф:  (:Medicine)-[:ЛІКУЄ]->(:Disease)
       (:Medicine)-[:ВИКЛИКАЄ]->(:Symptom)
       (:Medicine)-[:МАЄ_АНАЛОГ]->(:Medicine)
Вузли Medicine зберігають лише id і кілька полів для відображення; повна картка - у MongoDB.
Початкове наповнення - scripts/load_neo4j.py з prepared/*.csv.
"""
from __future__ import annotations

import logging
import re
import uuid
from typing import TYPE_CHECKING
from uuid import UUID

from app.domain.entities.medicine import Medicine
from app.domain.ports.outbound.graph_repository import GraphRepository

if TYPE_CHECKING:
    from neo4j import AsyncDriver

logger = logging.getLogger(__name__)

# Той самий простір імен і правило, що й у scripts/process_dataset.py (entity_id, normalize_disease),
# тож вузол хвороби, створений через API, збігається з вузлом із датасету.
NAMESPACE = uuid.UUID("12345678-1234-5678-1234-567812345678")

CONSTRAINTS = [
    "CREATE CONSTRAINT medicine_id IF NOT EXISTS FOR (m:Medicine) REQUIRE m.medicine_id IS UNIQUE",
    "CREATE CONSTRAINT disease_id IF NOT EXISTS FOR (d:Disease) REQUIRE d.disease_id IS UNIQUE",
    "CREATE CONSTRAINT symptom_id IF NOT EXISTS FOR (s:Symptom) REQUIRE s.symptom_id IS UNIQUE",
    "CREATE INDEX medicine_name IF NOT EXISTS FOR (m:Medicine) ON (m.name)",
    "CREATE INDEX disease_name IF NOT EXISTS FOR (d:Disease) ON (d.name)",
    "CREATE INDEX symptom_name IF NOT EXISTS FOR (s:Symptom) ON (s.name)",
]

UPSERT = """
UNWIND $batch AS row
MERGE (m:Medicine {medicine_id: row.medicine_id})
SET m.name = row.name, m.therapeutic_class = row.therapeutic_class,
    m.chemical_class = row.chemical_class, m.price = row.price
WITH m, row
CALL (m, row) {
    OPTIONAL MATCH (m)-[r:`ЛІКУЄ`|`ВИКЛИКАЄ`|`МАЄ_АНАЛОГ`]->()
    DELETE r
}
CALL (m, row) {
    UNWIND row.diseases AS d
    MERGE (x:Disease {disease_id: d.id}) ON CREATE SET x.name = d.name
    MERGE (m)-[:`ЛІКУЄ`]->(x)
}
CALL (m, row) {
    UNWIND row.symptoms AS s
    MERGE (x:Symptom {symptom_id: s.id}) ON CREATE SET x.name = s.name
    MERGE (m)-[:`ВИКЛИКАЄ`]->(x)
}
CALL (m, row) {
    UNWIND row.substitutes AS sub
    MATCH (a:Medicine {name: sub}) WHERE a <> m
    MERGE (m)-[:`МАЄ_АНАЛОГ`]->(a)
}
RETURN count(m) AS n
"""

# Глибина 1: прямі аналоги. Глибина 2: ще й аналоги аналогів (без самого препарату).
ANALOGUES = """
MATCH (m:Medicine {medicine_id: $id})-[:`МАЄ_АНАЛОГ`*1..%d]->(a:Medicine)
WHERE a <> m
  AND NOT EXISTS { MATCH (a)-[:`ВИКЛИКАЄ`]->(s:Symptom) WHERE s.name IN $exclude }
RETURN DISTINCT a.medicine_id AS id
LIMIT $limit
"""


def normalize_disease(use: str) -> str:
    return re.sub(r"^treatment of (the )?", "", use).strip()


def entity_id(kind: str, name: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{kind}:{name}"))


class Neo4jGraphAdapter(GraphRepository):
    def __init__(self, driver: AsyncDriver, database: str = "neo4j") -> None:
        self._driver = driver
        self._database = database

    async def _run(self, query: str, **params) -> list[dict]:
        async with self._driver.session(database=self._database) as session:
            result = await session.run(query, **params)
            return [record.data() async for record in result]

    async def ensure_constraints(self) -> None:
        """UNIQUE на medicine_id, disease_id, symptom_id (дають і індекси) + індекси за назвою."""
        for statement in CONSTRAINTS:
            await self._run(statement)

    @staticmethod
    def _row(m: Medicine) -> dict:
        diseases = {normalize_disease(u) for u in m.uses if u}
        return {
            "medicine_id": str(m.medicine_id), "name": m.name,
            "therapeutic_class": m.therapeutic_class, "chemical_class": m.chemical_class,
            "price": float(m.price),
            "diseases": [{"id": entity_id("disease", d), "name": d} for d in sorted(diseases)],
            "symptoms": [{"id": entity_id("symptom", s), "name": s} for s in dict.fromkeys(m.side_effects)],
            "substitutes": [s for s in dict.fromkeys(m.substitutes) if s and s != m.name],
        }

    async def upsert_many(self, medicines: list[Medicine]) -> int:
        """UNWIND $batch + MERGE вузлів і ребер. Ребра препарату перебудовуються наново,
        тому повторний виклик з тими самими даними нічого не дублює (ідемпотентно)."""
        if not medicines:
            return 0
        rows = await self._run(UPSERT, batch=[self._row(m) for m in medicines])
        count = int(rows[0]["n"]) if rows else 0
        logger.info("Neo4j: оновлено %d препаратів", count)
        return count

    async def find_analogues(self, medicine_id: UUID, depth: int = 1,
                             exclude_symptoms: list[str] | None = None, limit: int = 50) -> list[UUID]:
        depth = 2 if depth >= 2 else 1
        exclude = [s.strip().lower() for s in (exclude_symptoms or []) if s.strip()]
        rows = await self._run(ANALOGUES % depth, id=str(medicine_id), exclude=exclude, limit=limit)
        logger.debug("Neo4j: аналоги %s (глибина %d, без %s): %d", medicine_id, depth, exclude, len(rows))
        return [UUID(r["id"]) for r in rows]

    async def find_by_disease(self, disease_name: str, limit: int = 50) -> list[UUID]:
        rows = await self._run(
            "MATCH (m:Medicine)-[:`ЛІКУЄ`]->(d:Disease {name: $name}) RETURN m.medicine_id AS id LIMIT $limit",
            name=normalize_disease(disease_name.strip().lower()), limit=limit)
        return [UUID(r["id"]) for r in rows]

    async def exclude_by_symptom(self, medicine_ids: list[UUID], symptom_name: str) -> list[UUID]:
        rows = await self._run(
            "UNWIND $ids AS id MATCH (m:Medicine {medicine_id: id}) "
            "WHERE NOT EXISTS { MATCH (m)-[:`ВИКЛИКАЄ`]->(:Symptom {name: $symptom}) } "
            "RETURN m.medicine_id AS id",
            ids=[str(i) for i in medicine_ids], symptom=symptom_name.strip().lower())
        return [UUID(r["id"]) for r in rows]

    async def delete_medicine(self, medicine_id: UUID) -> bool:
        """DETACH DELETE: вузол разом з усіма його ребрами."""
        rows = await self._run(
            "MATCH (m:Medicine {medicine_id: $id}) DETACH DELETE m RETURN count(*) AS n", id=str(medicine_id))
        return bool(rows and rows[0]["n"])

    async def counts(self) -> dict[str, int]:
        """Кількість вузлів і ребер (для перевірки завантаження і стану системи)."""
        rows = await self._run(
            "CALL () { MATCH (m:Medicine) RETURN count(m) AS medicines } "
            "CALL () { MATCH ()-[r:`МАЄ_АНАЛОГ`]->() RETURN count(r) AS analogues } "
            "RETURN medicines, analogues")
        return rows[0] if rows else {"medicines": 0, "analogues": 0}
