#!/usr/bin/env python3
"""Схеми системи (етап 20): архітектура, топологія баз даних і розгортання.

На відміну від tools/arch_diagrams.py, ці схеми описують процеси, контейнери й дані, яких
немає в імпортах коду, тому їх задано вручну у форматі Graphviz DOT. Сірі пунктирні елементи -
частини, для яких у коді є лише каркас (класи й порти), але які ще не підключено.

Використання (з кореня проєкту):
    python tools/system_diagrams.py --out docs/diagrams --date 14.12.2026
PNG/SVG потребують Graphviz (команда dot).
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
from datetime import date
from pathlib import Path

HEAD = ('  graph [fontname="DejaVu Sans", fontsize=11, labelloc=t, pad=0.3, nodesep=0.35, ranksep=0.6];\n'
        '  node [fontname="DejaVu Sans", fontsize=10, shape=box, style="rounded,filled", fillcolor=white];\n'
        '  edge [fontname="DejaVu Sans", fontsize=9, color="#555555"];\n')
PLANNED = 'style="rounded,dashed", color="#9E9E9E", fontcolor="#757575", fillcolor="#FAFAFA"'
DB = 'shape=cylinder, style=filled'


def title(text: str, today: str, note: str = "") -> str:
    extra = f'<BR/><FONT POINT-SIZE="9">{note}</FONT>' if note else ""
    return f'  label=<<B>{text}</B><BR/><FONT POINT-SIZE="10">станом на {today}</FONT>{extra}>;\n'


def architecture(today: str) -> str:
    """UI -> Backend -> Cache -> DBs (вимога розділу 4 методички)."""
    return f"""digraph architecture {{
  rankdir=LR;
{HEAD}{title("Архітектура системи: UI → Backend → Cache → DBs", today,
             "суцільні елементи працюють; сірий пунктир - передбачено архітектурою, не використовується")}
  subgraph cluster_ui {{ label="Браузер (index.html)"; style="rounded,filled"; fillcolor="#E3ECFB"; color="#2F5DA8";
    ui_catalog [label="Каталог\\nфільтри, картка"];
    ui_analytics [label="Аналітика по шардах\\nкаталог і продажі"];
    ui_search [label="Повнотекстовий\\nпошук"];
    ui_logs [label="Логи\\n(живий потік)"];
    ui_load [label="Навантаження\\nслайдери, статистика"];
    ui_health [label="Стан системи"];
  }}

  subgraph cluster_api {{ label="API-процес: FastAPI + uvicorn (app.main:create_app)"; style="rounded,filled";
                          fillcolor="#E2F3E4"; color="#2E7D32";
    mw [label="RequestLoggingMiddleware\\nрядок журналу, request_id", fillcolor="#F1F8F1"];
    c_med [label="MedicineController\\n/api/medicines"];
    c_an [label="AnalyticsController\\n/api/analytics/stats, /sales"];
    c_search [label="SearchController\\n/api/search"];
    c_logs [label="LogsController\\n/api/logs, /stream (SSE)"];
    c_load [label="RateController, StatsStreamController\\n/api/load, /api/stream/stats (SSE)"];
    c_an2 [label="AnaloguesController,\\nSystemController"];
    gen [label="LoadGenerator →\\nобмежена черга →\\n4 IngestWorker", fillcolor="#F1F8F1"];
    reader [label="ShadowReader\\n(фонове читання)", fillcolor="#F1F8F1"];
    handlers [label="Обробники (application)\\nmap-reduce, пошук, CRUD + OCC,\\nаналоги, статистика", fillcolor="#F1F8F1"];
    ports [label="Вихідні порти (domain)\\nDocumentRepository, SearchIndex, GraphRepository,\\nCacheStore, ShardAnalytics, LoadTarget, LogStore", fillcolor="#FFF3D6"];
    logbuf [label="MemoryLogStore\\n+ logs/app.log", fillcolor="#FBE3E3"];
  }}

  redis [label="Redis\\nкеш результатів пошуку (TTL)", {DB}, fillcolor="#FBE3E3"];
  es [label="Elasticsearch\\nіндекс medicines", {DB}, fillcolor="#FBE3E3"];
  subgraph cluster_mongo {{ label="Кластер MongoDB"; style="rounded,filled"; fillcolor="#FFF8E7"; color="#B8860B";
    mongos [label="mongos :27017\\nмаршрутизатор"];
    shards [label="5 шард\\nshard1rs … shard5rs", {DB}, fillcolor="#FFF3D6"];
    mongos -> shards;
  }}

  neo4j [label="Neo4j\\nграф аналогів", {DB}, fillcolor="#E8E0F5"];
  rabbit [label="RabbitMQ\\n(замість нього - черга в пам'яті)", {PLANNED}];

  ui_catalog -> c_med [label="REST"];
  ui_analytics -> c_an [label="REST"];
  ui_search -> c_search [label="REST"];
  c_logs -> ui_logs [label="Server-Sent Events", color="#2F5DA8"];
  ui_load -> c_load [label="REST"];
  c_load -> ui_load [label="SSE", color="#2F5DA8"];
  ui_health -> c_an2 [label="REST"];
  {{c_med c_an c_search c_load c_an2}} -> handlers;
  c_load -> gen;
  c_load -> reader;
  gen -> handlers [label="IngestDocument"];
  reader -> handlers [label="картка, пошук,\\nфільтр"];
  c_logs -> logbuf [style=dashed];
  handlers -> ports;
  ports -> redis [label="1. кеш"];
  ports -> es [label="2. текстовий пошук"];
  ports -> mongos [label="3. картки, map-reduce,\\nCRUD"];
  ports -> neo4j [label="4. аналоги"];
  gen -> rabbit [style=dashed, color="#9E9E9E"];
}}
"""


def topology(today: str) -> str:
    """Розташування нод, що де лежить і як ідуть читання й запис."""
    shard_rows = {
        "shard1rs": "medicines: 45 128 (20,3 %)<BR/>sales: 51 364 (25,4 %)",
        "shard2rs": "medicines: 49 728 (22,3 %)<BR/>sales: 40 395 (20,0 %)",
        "shard3rs": "medicines: 47 163 (21,2 %)<BR/>sales: 34 192 (16,9 %)",
        "shard4rs": "medicines: 40 620 (18,2 %)<BR/>sales: 35 267 (17,4 %)",
        "shard5rs": "medicines: 40 186 (18,0 %)<BR/>sales: 41 020 (20,3 %)",
    }
    shards = ""
    for i, (name, rows) in enumerate(shard_rows.items(), 1):
        port = 27018 + i
        nodes = (f"3 вузли: mongo-shard{i}, -{i}b, -{i}c" if i <= 3
                 else "replica set з 1 вузла, mongo.scale.yml")
        shards += (f'    {name} [shape=cylinder, fillcolor="#FFF3D6", label=<<B>{name}</B> '
                   f'(mongo-shard{i})<BR/><FONT POINT-SIZE="9">{nodes}<BR/>'
                   f'{rows}</FONT>>];\n')
    return f"""digraph topology {{
  rankdir=TB;
{HEAD}{title("Топологія баз даних і розподіл запитів", today,
             "кількості документів - після динамічного балансування (підрозділ 10.7) і генерації продажів (11.8)")}
  app [label="API-процес\\n(PyMongo / Beanie, Elasticsearch, Redis)", fillcolor="#E2F3E4", color="#2E7D32"];

  subgraph cluster_mongo {{ label="Кластер MongoDB 7.0 (Docker)"; style="rounded,filled"; fillcolor="#FFFDF5"; color="#B8860B";
    mongos [label=<<B>mongos</B> :27017<BR/><FONT POINT-SIZE="9">єдина точка входу;<BR/>адресує запит за ключем шардінгу</FONT>>,
            fillcolor="#FFF3D6"];
    cfg [shape=cylinder, fillcolor="#F7D9D9", label=<<B>mongo-config</B> (cfgrs, 3 вузли)<BR/><FONT POINT-SIZE="9">метадані: діапазони ключів,<BR/>власник кожного діапазону,<BR/>балансувальник</FONT>>];
    {{ rank=same; mongos; cfg; }}
    mongos -> cfg [style=dashed, label="читає таблицю діапазонів"];
{shards}    keys [shape=note, fillcolor="#FFFDE7", label=<<B>Ключі шардінгу</B><BR ALIGN="LEFT"/>medicines: {{therapeutic_class, medicine_id}}, 32 діапазони<BR ALIGN="LEFT"/>sales: {{medicine_id, sold_at}}, 16+ діапазонів<BR ALIGN="LEFT"/>medicines_bench: {{therapeutic_class, medicine_id}}<BR ALIGN="LEFT"/>medicines_stream (генератор): {{_id: hashed}}<BR ALIGN="LEFT"/>search_log, ingest_log (time series, TTL) - без шардінгу,<BR ALIGN="LEFT"/>на первинній шарді бази medicine<BR ALIGN="LEFT"/>>];
    mongos -> {{shard1rs shard2rs shard3rs shard4rs shard5rs}};
  }}

  es [shape=cylinder, fillcolor="#FBE3E3", label=<<B>Elasticsearch</B> :9200<BR/><FONT POINT-SIZE="9">1 вузол, індекс medicines<BR/>(текст інструкцій)</FONT>>];
  redis [shape=cylinder, fillcolor="#FBE3E3", label=<<B>Redis</B> :6379<BR/><FONT POINT-SIZE="9">кеш пошуку й аналогів з TTL,<BR/>config:rate</FONT>>];
  neo4j [shape=cylinder, fillcolor="#E8E0F5", label=<<B>Neo4j</B> :7687<BR/><FONT POINT-SIZE="9">Medicine, Disease, Symptom;<BR/>ЛІКУЄ, ВИКЛИКАЄ, МАЄ_АНАЛОГ</FONT>>];

  app -> mongos [label="усі запити MongoDB"];
  app -> es [label="пошук за текстом"];
  app -> redis [label="перевірка кешу"];
  app -> neo4j [label="аналоги"];

  routes [shape=note, fillcolor="#F5F5F5", label=<<B>Як mongos розподіляє запити</B><BR ALIGN="LEFT"/>запис: за значенням ключа - на PRIMARY шарди, що володіє діапазоном (w: majority)<BR ALIGN="LEFT"/>фільтр за therapeutic_class: лише шарди з діапазонами цього класу<BR ALIGN="LEFT"/>картка за _id: на всі шарди (_id не є префіксом ключа)<BR ALIGN="LEFT"/>статистика і продажі: map паралельно на кожній шарді (з SECONDARY), reduce у застосунку<BR ALIGN="LEFT"/>картки, каталог, CRUD: з PRIMARY (read_preference: primary)<BR ALIGN="LEFT"/>>];
  shard3rs -> routes [style=invis];
  {{ rank=same; app; es; redis; neo4j; }}
}}
"""


def deployment(today: str) -> str:
    """Що в яких контейнерах і яким файлом compose запускається."""
    return f"""digraph deployment {{
  rankdir=LR;
{HEAD}{title("Схема розгортання: контейнери Docker і процес застосунку", today)}
  subgraph cluster_host {{ label="Комп'ютер розробника (Windows, Docker Desktop)"; style="rounded,filled";
                           fillcolor="#F7F7F7"; color="#666666";
    browser [label="Браузер\\nhttp://127.0.0.1:8000", fillcolor="#E3ECFB", color="#2F5DA8"];
    api [label="uvicorn app.main:create_app\\n:8000, config.yaml\\nlogs/app.log", fillcolor="#E2F3E4", color="#2E7D32"];
    browser -> api [label="HTTP / SSE"];

    subgraph cluster_mongo {{ label="docker-compose.mongo.yml (+ mongo.scale.yml)"; style="rounded,filled";
                              fillcolor="#FFF8E7"; color="#B8860B";
      mongos [label="mongos\\n127.0.0.1:27017"];
      cfg [label="mongo-config", shape=cylinder, style=filled, fillcolor="#F7D9D9"];
      s123 [label="mongo-shard1..3", shape=cylinder, style=filled, fillcolor="#FFF3D6"];
      reps [label="репліки: shard1b/c (mongo.replica.yml),\\nshard2b/c, shard3b/c, configsvr2/3\\n(mongo.replica-all.yml)", shape=cylinder, style=filled, fillcolor="#FFF3D6"];
      s45 [label="mongo-shard4..5\\n(mongo.scale.yml)", shape=cylinder, style=filled, fillcolor="#FFF3D6"];
      init [label="mongo-init,\\nmongo-init-scale\\n(разові)", style="rounded,dashed"];
      mongos -> {{cfg s123 s45}};
      s123 -> reps [style=dashed, label="oplog"];
      init -> mongos [style=dashed, label="addShard"];
    }}
    subgraph cluster_search {{ label="docker-compose.search.yml"; style="rounded,filled"; fillcolor="#FCEDED"; color="#B23A3A";
      es [label="medicine-elasticsearch\\n127.0.0.1:9200", shape=cylinder, style=filled, fillcolor="#FBE3E3"];
      redis [label="medicine-redis\\n127.0.0.1:6379", shape=cylinder, style=filled, fillcolor="#FBE3E3"];
    }}
    subgraph cluster_graph {{ label="docker-compose.graph.yml"; style="rounded,filled"; fillcolor="#F3EEFA"; color="#6A4BA3";
      neo4j [label="medicine-neo4j\\n127.0.0.1:7687, :7474", shape=cylinder, style=filled, fillcolor="#E8E0F5"];
    }}
    api -> mongos;
    api -> es;
    api -> redis;
    api -> neo4j;
  }}

  subgraph cluster_cloud {{ label="Хмарне розгортання (етап 9)"; style="rounded,filled"; fillcolor="#F3EEFB"; color="#6A4BA3";
    render [label="Render\\nвебзастосунок"];
    atlas [label="MongoDB Atlas\\n(без шардінгу)", shape=cylinder, style=filled, fillcolor="#EDE7F6"];
    render -> atlas;
  }}
}}
"""


DIAGRAMS = {"12_architecture": architecture, "13_db_topology": topology, "14_deployment": deployment}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="docs/diagrams")
    ap.add_argument("--date", default=date.today().strftime("%d.%m.%Y"))
    args = ap.parse_args()
    out = Path(__file__).resolve().parents[1] / args.out
    out.mkdir(parents=True, exist_ok=True)
    has_dot = shutil.which("dot") is not None
    for name, build in DIAGRAMS.items():
        path = out / f"{name}.dot"
        path.write_text(build(args.date), encoding="utf-8")
        if has_dot:
            for fmt, extra in (("png", ["-Gdpi=200"]), ("svg", [])):
                subprocess.run(["dot", f"-T{fmt}", *extra, str(path), "-o", str(path.with_suffix("." + fmt))],
                               check=True)
    print(f"Схеми збережено в {out}" + ("" if has_dot else " (лише .dot: Graphviz не знайдено)"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
