"""Завантаження графа в Neo4j з prepared/ (вузли і ребра будує scripts/process_dataset.py).

    (:Medicine)-[:ЛІКУЄ]->(:Disease)       treats.csv   (+ diseases.csv)
    (:Medicine)-[:ВИКЛИКАЄ]->(:Symptom)    causes.csv   (+ symptoms.csv)
    (:Medicine)-[:МАЄ_АНАЛОГ]->(:Medicine) analogs.csv

Вузли Medicine - з prepared/medicines.jsonl (id, назва, клас, ціна). Запис пакетами
UNWIND по 10 000 рядків; MERGE за унікальними id, тому повторний запуск нічого не дублює.

    python scripts/load_neo4j.py              # усе (кілька хвилин)
    python scripts/load_neo4j.py --limit 20000  # швидка перевірка: перші N рядків кожного файлу
    python scripts/load_neo4j.py --drop       # спершу очистити граф
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
import time
from itertools import islice
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neo4j import AsyncGraphDatabase  # noqa: E402

from app.infrastructure.persistence.neo4j_graph_adapter import CONSTRAINTS  # noqa: E402
from app.infrastructure.settings import load_settings  # noqa: E402

BATCH = 10_000

MEDICINES = """UNWIND $rows AS r
MERGE (m:Medicine {medicine_id: r.medicine_id})
SET m.name = r.name, m.therapeutic_class = r.therapeutic_class,
    m.chemical_class = r.chemical_class, m.price = r.price"""
DISEASES = "UNWIND $rows AS r MERGE (d:Disease {disease_id: r.disease_id}) SET d.name = r.name, d.drug_count = toInteger(r.drug_count)"
SYMPTOMS = "UNWIND $rows AS r MERGE (s:Symptom {symptom_id: r.symptom_id}) SET s.name = r.name, s.drug_count = toInteger(r.drug_count)"
TREATS = """UNWIND $rows AS r
MATCH (m:Medicine {medicine_id: r.medicine_id}) MATCH (d:Disease {disease_id: r.disease_id})
MERGE (m)-[:`ЛІКУЄ`]->(d)"""
CAUSES = """UNWIND $rows AS r
MATCH (m:Medicine {medicine_id: r.medicine_id}) MATCH (s:Symptom {symptom_id: r.symptom_id})
MERGE (m)-[:`ВИКЛИКАЄ`]->(s)"""
ANALOGS = """UNWIND $rows AS r
MATCH (m:Medicine {medicine_id: r.medicine_id}) MATCH (a:Medicine {medicine_id: r.substitute_id})
MERGE (m)-[:`МАЄ_АНАЛОГ`]->(a)"""


def medicine_rows(path: Path):
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                d = json.loads(line)
                yield {"medicine_id": d["medicine_id"], "name": d["name"],
                       "therapeutic_class": d.get("therapeutic_class"),
                       "chemical_class": d.get("chemical_class"), "price": d.get("price")}


def csv_rows(path: Path):
    with path.open(encoding="utf-8") as f:
        yield from csv.DictReader(f)


async def load(session, title: str, query: str, rows, limit: int | None) -> int:
    rows = iter(rows if limit is None else islice(rows, limit))
    total, started = 0, time.perf_counter()
    async def work(tx, batch):
        result = await tx.run(query, rows=batch)
        await result.consume()

    while batch := list(islice(rows, BATCH)):
        await session.execute_write(work, batch)
        total += len(batch)
        rate = total / max(time.perf_counter() - started, 1e-6)
        print(f"\r  {title}: {total:,} ({rate:,.0f}/с)".replace(",", " "), end="", flush=True)
    print(f"\r  {title}: {total:,} за {time.perf_counter() - started:.1f} с          ".replace(",", " "))
    return total


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--prepared", default=str(ROOT / "prepared"))
    parser.add_argument("--config", default=str(ROOT / "config.yaml"))
    parser.add_argument("--limit", type=int, default=None, help="лише перші N рядків кожного файлу")
    parser.add_argument("--drop", action="store_true", help="видалити весь граф перед завантаженням")
    args = parser.parse_args()

    settings = load_settings(args.config).neo4j
    prepared = Path(args.prepared)
    driver = AsyncGraphDatabase.driver(settings.uri, auth=(settings.user, settings.password))
    started = time.perf_counter()
    try:
        await driver.verify_connectivity()
        async with driver.session() as session:
            if args.drop:
                print("Очищення графа...")
                await session.run("MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS")
            for statement in CONSTRAINTS:
                await session.run(statement)
            print("Обмеження й індекси створено")
            await load(session, "Medicine", MEDICINES, medicine_rows(prepared / "medicines.jsonl"), args.limit)
            await load(session, "Disease", DISEASES, csv_rows(prepared / "diseases.csv"), args.limit)
            await load(session, "Symptom", SYMPTOMS, csv_rows(prepared / "symptoms.csv"), args.limit)
            await load(session, "ЛІКУЄ", TREATS, csv_rows(prepared / "treats.csv"), args.limit)
            await load(session, "ВИКЛИКАЄ", CAUSES, csv_rows(prepared / "causes.csv"), args.limit)
            await load(session, "МАЄ_АНАЛОГ", ANALOGS, csv_rows(prepared / "analogs.csv"), args.limit)
            result = await session.run(
                "CALL () { MATCH (n) RETURN count(n) AS nodes } CALL () { MATCH ()-[r]->() RETURN count(r) AS edges } "
                "RETURN nodes, edges")
            record = await result.single()
            print(f"Готово за {time.perf_counter() - started:.0f} с: вузлів {record['nodes']:,}, "
                  f"ребер {record['edges']:,}".replace(",", " "))
    finally:
        await driver.close()


if __name__ == "__main__":
    asyncio.run(main())
