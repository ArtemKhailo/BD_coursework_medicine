"""Навантажувальне тестування: RPS і затримка запису, читання і читання під час запису,
пропускна здатність кожного шару системи (діаграма «лійка»).

Застосунок і всі бази мають бути запущені. Для чесних вимірювань - без --reload і без
журналу кожного запиту в консоль (на Windows вивід у консоль сам обмежує сервер ~100 запитами/с),
вкладки браузера із сайтом закрити:
    $env:LOG_LEVEL="WARNING"; python -m uvicorn app.main:create_app --factory
    python scripts/load_test.py                 # повний прогін, ~5 хв
    python scripts/load_test.py --quick         # коротші кроки, ~2 хв

Результат: results/load_test/results.json і графіки
    read_latency.png      - фактичний RPS і затримка p50/p95 читання від заданого RPS
    write_throughput.png  - фактична швидкість запису (за БД) від заданої, заповнення черги
    read_under_write.png  - p95 читання без запису і під час запису
    throughput_funnel.png - пропускна здатність шарів від найвужчого до найширшого

Запис за замовчуванням іде з ОКРЕМОГО процесу (python -m workers.load_runner), як у робочій
системі, де генератор не ділить процесор з API; --writer api - через вкладку «Навантаження».

Читання: відкрита модель навантаження (запити відправляються за розкладом, не чекаючи
відповіді), суміш як у фонового читача: 40 % картка, 40 % пошук (20 % повторів), 20 % фільтр.
Систему вважаємо перевантаженою, коли p95 > 100 мс (вимога методички) або фактичний RPS
нижчий за 90 % заданого.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import random
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402

from app.infrastructure.settings import load_settings  # noqa: E402

OUT = ROOT / "results" / "load_test"
LATENCY_LIMIT_MS = 100
CLASSES = ["anti infectives", "pain analgesics", "cardiac", "neuro cns", "gastro intestinal",
           "respiratory", "derma", "anti diabetic"]


# --------------------------------------------------------------------------- дані для запитів
class Workload:
    def __init__(self, ids: list[str], queries: list[str], seed: int = 7) -> None:
        self.ids = ids
        self.queries = queries
        self.rng = random.Random(seed)
        self.pos = 0
        self.history: list[str] = []

    def next_query(self) -> str:
        if self.history and self.rng.random() < 0.2:
            return self.rng.choice(self.history)
        query = self.queries[self.pos % len(self.queries)]
        self.pos += 1
        self.history = (self.history + [query])[-200:]
        return query

    def request(self) -> tuple[str, dict]:
        roll = self.rng.random()
        if roll < 0.4:
            return f"/api/medicines/{self.rng.choice(self.ids)}", {}
        if roll < 0.8:
            return "/api/search", {"q": self.next_query(), "limit": 10}
        return "/api/medicines", {"therapeutic_class": self.rng.choice(CLASSES),
                                  "offset": self.rng.randint(0, 100), "limit": 20}


async def prepare(client: httpx.AsyncClient) -> Workload:
    ids: list[str] = []
    for therapeutic_class in CLASSES:
        response = await client.get("/api/medicines", params={"therapeutic_class": therapeutic_class, "limit": 100})
        response.raise_for_status()
        ids += [item["medicine_id"] for item in response.json()["items"]]
    path = ROOT / "prepared" / "search_queries.csv"
    if path.exists():
        with path.open(encoding="utf-8") as f:
            queries = list(dict.fromkeys(row["raw_query"] for row in csv.DictReader(f)))
    else:
        queries = ["paracetamol", "fever", "headache", "cough", "nausea", "diabetes", "allergy"]
    random.Random(1).shuffle(queries)
    print(f"Підготовка: {len(ids)} id препаратів, {len(queries)} пошукових запитів")
    return Workload(ids, queries)


# --------------------------------------------------------------------------- вимірювання
def summary(latencies: list[float], errors: int, elapsed: float, target: float | None = None,
            first_error: str = "") -> dict:
    ok = len(latencies)
    values = sorted(latencies)

    def pct(p: float) -> float:
        return round(values[min(len(values) - 1, int(len(values) * p))], 1) if values else 0.0
    result = {
        "achieved_rps": round(ok / elapsed, 1), "ok": ok, "errors": errors,
        "p50_ms": pct(0.50), "p95_ms": pct(0.95), "p99_ms": pct(0.99),
        "mean_ms": round(statistics.fmean(values), 1) if values else 0.0,
    }
    if first_error:
        result["first_error"] = first_error
    if target is not None:
        result["target_rps"] = target
        result["overloaded"] = result["p95_ms"] > LATENCY_LIMIT_MS or result["achieved_rps"] < 0.9 * target
    return result


async def open_loop(client: httpx.AsyncClient, workload: Workload, rate: float, duration: float) -> dict:
    latencies: list[float] = []
    errors = 0
    first_error = ""

    async def one(path: str, params: dict) -> None:
        nonlocal errors, first_error
        started = time.perf_counter()
        try:
            response = await client.get(path, params=params)
            if response.status_code >= 400 and response.status_code != 404:
                errors += 1
                first_error = first_error or f"{path}: HTTP {response.status_code} {response.text[:120]}"
                return
        except httpx.HTTPError as exc:
            errors += 1
            first_error = first_error or f"{path}: {type(exc).__name__} {str(exc)[:120]}"
            return
        latencies.append((time.perf_counter() - started) * 1000)

    tasks = []
    started = time.perf_counter()
    for i in range(int(rate * duration)):
        delay = started + i / rate - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        tasks.append(asyncio.create_task(one(*workload.request())))
    await asyncio.gather(*tasks)
    return summary(latencies, errors, max(time.perf_counter() - started, duration), rate, first_error)


async def closed_loop(action, concurrency: int, duration: float) -> dict:
    """Скільки операцій на секунду витримує шар: concurrency клієнтів без пауз."""
    latencies: list[float] = []
    errors = 0
    first_error = ""
    deadline = time.perf_counter() + duration

    async def worker() -> None:
        nonlocal errors, first_error
        while time.perf_counter() < deadline:
            started = time.perf_counter()
            try:
                await action()
            except Exception as exc:  # noqa: BLE001
                errors += 1
                first_error = first_error or f"{type(exc).__name__}: {str(exc)[:160]}"
                await asyncio.sleep(0.05)       # не крутити цикл помилок на повній швидкості
                continue
            latencies.append((time.perf_counter() - started) * 1000)

    started = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return summary(latencies, errors, time.perf_counter() - started, first_error=first_error)


# --------------------------------------------------------------------------- сценарії
async def read_steps(client, workload, rates, duration, title) -> list[dict]:
    print(f"\n{title}")
    print(f"{'задано':>8} {'факт':>8} {'p50':>7} {'p95':>7} {'p99':>7} {'помилки':>8}")
    rows = []
    for rate in rates:
        row = await open_loop(client, workload, rate, duration)
        rows.append(row)
        mark = "  <- перевантаження" if row["overloaded"] else ""
        print(f"{rate:>8} {row['achieved_rps']:>8} {row['p50_ms']:>7} {row['p95_ms']:>7} {row['p99_ms']:>7} "
              f"{row['errors']:>8}{mark}")
        if row.get("first_error"):
            print(f"           перша помилка: {row['first_error']}")
        if row["errors"] > 0.2 * rate * duration or row["p95_ms"] > 3000:
            print("  далі не збільшуємо: система не встигає")
            break
    return rows


async def set_load(client, **body) -> dict:
    response = await client.put("/api/load", json=body)
    response.raise_for_status()
    return response.json()


class Writer:
    """Генератор запису: окремий процес (за замовчуванням) або вкладка «Навантаження» в API."""

    def __init__(self, client: httpx.AsyncClient, mode: str) -> None:
        self.client = client
        self.mode = mode
        self.proc: subprocess.Popen | None = None

    async def start(self, rate: int) -> None:
        if self.mode == "api":
            await set_load(self.client, write_enabled=True, write_rate=rate)
            return
        env = {**os.environ, "LOG_LEVEL": "WARNING", "PYTHONPATH": str(ROOT)}
        self.proc = subprocess.Popen([sys.executable, "-m", "workers.load_runner", "--rate", str(rate)],
                                     cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        await asyncio.sleep(5)                       # старт процесу і підключення до баз
        if self.proc.poll() is not None:
            raise RuntimeError("workers.load_runner не запустився: python -m workers.load_runner --rate 100")

    async def set_rate(self, rate: int) -> None:
        if self.mode == "api":
            await set_load(self.client, write_rate=rate)
        else:                                        # генератор читає config:rate з Redis
            (await self.client.put("/api/rate", json={"rate": rate})).raise_for_status()

    async def stop(self) -> None:
        if self.mode == "api":
            await set_load(self.client, write_enabled=False)
        elif self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=15)
            self.proc = None


async def write_steps(client, writer: Writer, rates, duration) -> list[dict]:
    where = "окремий процес" if writer.mode == "process" else "процес API"
    print(f"\nЗапис у БД (генератор -> черга -> записувачі -> MongoDB medicines_stream, {where})")
    print(f"{'задано':>8} {'факт за БД':>11} {'черга':>9}")
    rows = []
    await writer.start(rates[0])
    try:
        for rate in rates:
            await writer.set_rate(rate)
            await asyncio.sleep(3)                   # розгін
            speeds, queue = [], []
            for _ in range(int(duration)):
                await asyncio.sleep(1)
                stats = (await client.get("/api/stats")).json()
                speeds.append(stats["write_per_sec"])
                queue.append(stats["load"]["queue_size"] / max(stats["load"]["queue_max"], 1))
            speeds = speeds[1:] or speeds            # перший знімок ще захоплює розгін
            row = {"target_rps": rate, "achieved_rps": round(statistics.fmean(speeds), 1),
                   "queue_fill": round(statistics.fmean(queue), 2) if writer.mode == "api" else None}
            row["overloaded"] = row["achieved_rps"] < 0.85 * rate
            rows.append(row)
            mark = "  <- впираємось у запис" if row["overloaded"] else ""
            fill = f"{row['queue_fill']:>8.0%}" if row["queue_fill"] is not None else f"{'-':>8}"
            print(f"{rate:>8} {row['achieved_rps']:>11} {fill}{mark}")
    finally:
        await writer.stop()
    return rows


async def funnel(client, workload, settings, write_max: float, duration: float) -> list[dict]:
    """Пропускна здатність кожного шару окремо (закритий цикл, без пауз)."""
    from elasticsearch import AsyncElasticsearch
    from neo4j import AsyncGraphDatabase
    from pymongo import AsyncMongoClient
    from redis.asyncio import Redis

    print("\nПропускна здатність шарів (закритий цикл)")
    layers = []

    async def measure(name, action, concurrency, note):
        try:
            row = await closed_loop(action, concurrency, duration)
        except Exception as exc:  # noqa: BLE001
            print(f"  {name}: не виміряно ({exc})")
            return
        row.update({"layer": name, "note": note})
        if not row["ok"]:
            print(f"  {name}: усі запити з помилкою ({row['errors']}): {row.get('first_error', '')}")
            return
        layers.append(row)
        rps = f"{row['achieved_rps']:,.0f}".replace(",", " ")
        print(f"  {name:<38} {rps:>10} оп/с   p95 {row['p95_ms']} мс")

    async def section(name, coro):
        try:
            await coro
        except Exception as exc:  # noqa: BLE001 - шар недоступний: решта вимірювань триває
            print(f"  {name}: не виміряно ({str(exc).splitlines()[0][:80]})")

    async def redis_layer():
        redis = Redis.from_url(settings.redis.url)
        try:
            await redis.set("load_test:key", "x" * 2000)
            await measure("Кеш Redis (GET готової відповіді)", lambda: redis.get("load_test:key"), 50,
                          "in-memory, мережа localhost")
            await redis.delete("load_test:key")
        finally:
            await redis.aclose()

    async def api_layer():
        await measure("Бекенд API без БД (GET /health)", lambda: client.get("/health"), 50,
                      "CPU: FastAPI + серіалізація, один процес uvicorn")
        hot = workload.queries[0]
        await client.get("/api/search", params={"q": hot})
        await measure("Пошук через API, влучання в кеш", lambda: client.get("/api/search", params={"q": hot}), 50,
                      "Redis + запис у search_log")

    async def mongo_layer():
        mongo = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=3000)
        try:
            collection = mongo[settings.mongo.database]["medicines"]
            ids = workload.ids
            await measure("MongoDB: читання картки за _id",
                          lambda: collection.find_one({"_id": random.choice(ids)}), 50,
                          "scatter-gather на всі шарди через mongos")
        finally:
            await mongo.close()

    async def es_layer():
        es = AsyncElasticsearch(settings.elastic.url)
        try:
            queries = iter(workload.queries * 10)
            await measure("Elasticsearch: пошук без кешу",
                          lambda: es.search(index=settings.elastic.index,
                                            query={"match": {"full_description": next(queries)}}, size=10),
                          20, "інвертований індекс, унікальні запити")
        finally:
            await es.close()

    async def neo4j_layer():
        driver = AsyncGraphDatabase.driver(settings.neo4j.uri, auth=(settings.neo4j.user, settings.neo4j.password))
        ids = workload.ids

        async def analogues():
            async with driver.session() as session:
                result = await session.run(
                    "MATCH (m:Medicine {medicine_id: $id})-[:`МАЄ_АНАЛОГ`]->(a) RETURN a.medicine_id LIMIT 50",
                    id=random.choice(ids))
                await result.consume()
        try:
            await driver.verify_connectivity()
            await measure("Neo4j: аналоги (обхід графа)", analogues, 10, "глибина 1")
        finally:
            await driver.close()

    for name, coro in [("Redis", redis_layer()), ("API", api_layer()), ("MongoDB", mongo_layer()),
                       ("Elasticsearch", es_layer()), ("Neo4j", neo4j_layer())]:
        await section(name, coro)

    if write_max:
        layers.append({"layer": "Запис у MongoDB (генератор, за БД)", "achieved_rps": write_max,
                       "note": "insert_many пакетами, 4 записувачі, write_concern majority"})
        rps = f"{write_max:,.0f}".replace(",", " ")
        print(f"  {'Запис у MongoDB (з тесту запису)':<38} {rps:>10} док/с")
    return sorted(layers, key=lambda r: r["achieved_rps"])


# --------------------------------------------------------------------------- графіки
def plots(results: dict) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    read = results.get("read", [])
    if read:
        fig, ax = plt.subplots(figsize=(9, 5))
        x = [r["target_rps"] for r in read]
        ax.plot(x, [r["achieved_rps"] for r in read], "o-", color="#0f766e", label="фактичний RPS")
        ax.plot(x, x, "--", color="#94a3b8", label="заданий RPS")
        ax.set_xlabel("Заданий RPS (читання)")
        ax.set_ylabel("Фактичний RPS")
        ax2 = ax.twinx()
        ax2.plot(x, [r["p50_ms"] for r in read], "s-", color="#7c3aed", label="p50, мс")
        ax2.plot(x, [r["p95_ms"] for r in read], "^-", color="#dc2626", label="p95, мс")
        ax2.axhline(LATENCY_LIMIT_MS, color="#dc2626", linestyle=":", label="100 мс")
        ax2.set_ylabel("Затримка, мс")
        lines = ax.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
        labels = ax.get_legend_handles_labels()[1] + ax2.get_legend_handles_labels()[1]
        ax.legend(lines, labels, loc="upper left")
        ax.set_title("Читання: RPS і затримка")
        ax.grid(alpha=0.3)
        fig.tight_layout()
        fig.savefig(OUT / "read_latency.png", dpi=200)
        plt.close(fig)

    write = results.get("write", [])
    if write:
        fig, ax = plt.subplots(figsize=(9, 5))
        x = [r["target_rps"] for r in write]
        ax.plot(x, [r["achieved_rps"] for r in write], "o-", color="#0f766e", label="фактично (за БД)")
        ax.plot(x, x, "--", color="#94a3b8", label="задано")
        ax.set_xlabel("Задана швидкість запису, док/с")
        ax.set_ylabel("Фактична швидкість, док/с")
        ax2 = ax.twinx()
        ax2.bar(x, [(r["queue_fill"] or 0) * 100 for r in write], width=[v * 0.15 for v in x], alpha=0.25,
                color="#f59e0b", label="заповнення черги, % (режим --writer api)")
        ax2.set_ylim(0, 110)
        ax2.set_ylabel("Черга, %")
        lines = ax.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
        labels = ax.get_legend_handles_labels()[1] + ax2.get_legend_handles_labels()[1]
        ax.legend(lines, labels, loc="upper left")
        ax.set_title("Запис у MongoDB: задана і фактична швидкість")
        ax.grid(alpha=0.3)
        fig.tight_layout()
        fig.savefig(OUT / "write_throughput.png", dpi=200)
        plt.close(fig)

    under = results.get("read_under_write", [])
    if read and under:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.plot([r["target_rps"] for r in read], [r["p95_ms"] for r in read], "o-", color="#0f766e",
                label="p95 без запису")
        ax.plot([r["target_rps"] for r in under], [r["p95_ms"] for r in under], "o-", color="#dc2626",
                label=f"p95 під час запису {results.get('write_during_read', '')} док/с")
        ax.axhline(LATENCY_LIMIT_MS, color="#64748b", linestyle=":", label="100 мс")
        ax.set_xlabel("Заданий RPS (читання)")
        ax.set_ylabel("p95, мс")
        ax.set_title("Читання під час запису")
        ax.legend()
        ax.grid(alpha=0.3)
        fig.tight_layout()
        fig.savefig(OUT / "read_under_write.png", dpi=200)
        plt.close(fig)

    layers = results.get("funnel", [])
    if layers:
        fig, ax = plt.subplots(figsize=(10, 0.6 * len(layers) + 1.5))
        names = [r["layer"] for r in layers]
        values = [max(r["achieved_rps"], 1) for r in layers]
        colors = ["#dc2626" if i == 0 else "#0f766e" for i in range(len(layers))]
        ax.barh(names, values, color=colors)
        ax.set_xscale("log")
        ax.invert_yaxis()                   # найвужче місце - угорі, як у лійці
        for i, v in enumerate(values):
            ax.text(v * 1.05, i, f"{v:,.0f}".replace(",", " "), va="center", fontsize=9)
        ax.set_xlabel("Операцій за секунду (логарифмічна шкала)")
        ax.set_title("Пропускна здатність шарів: від найвужчого (угорі) до найширшого")
        ax.grid(axis="x", alpha=0.3)
        fig.tight_layout()
        fig.savefig(OUT / "throughput_funnel.png", dpi=200)
        plt.close(fig)


# --------------------------------------------------------------------------- запуск
async def main() -> None:
    parser = argparse.ArgumentParser(description="Навантажувальне тестування")
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--quick", action="store_true", help="кроки по 5 с замість 10-15")
    parser.add_argument("--read-rates", type=int, nargs="+", default=[10, 25, 50, 100, 200, 400, 800])
    parser.add_argument("--write-rates", type=int, nargs="+", default=[100, 500, 1000, 2000, 3500, 5000])
    parser.add_argument("--skip", nargs="*", default=[], choices=["read", "write", "mixed", "funnel"])
    parser.add_argument("--writer", choices=["process", "api"], default="process",
                        help="звідки писати: окремий процес (за замовчуванням) або генератор у процесі API")
    args = parser.parse_args()
    read_duration = 5 if args.quick else 10
    write_duration = 5 if args.quick else 12

    OUT.mkdir(parents=True, exist_ok=True)
    settings = load_settings(ROOT / "config.yaml")
    results: dict = {"date": time.strftime("%Y-%m-%d %H:%M"), "latency_limit_ms": LATENCY_LIMIT_MS}
    limits = httpx.Limits(max_connections=300, max_keepalive_connections=300)
    async with httpx.AsyncClient(base_url=args.base, timeout=15, limits=limits) as client:
        workload = await prepare(client)
        writer = Writer(client, args.writer)
        results["writer"] = args.writer
        await set_load(client, write_enabled=False, read_enabled=False)   # фонові процеси не заважають

        if "read" not in args.skip:
            results["read"] = await read_steps(client, workload, args.read_rates, read_duration,
                                               "Читання (без запису)")
        if "write" not in args.skip:
            results["write"] = await write_steps(client, writer, args.write_rates, write_duration)
        write_max = max((r["achieved_rps"] for r in results.get("write", [])), default=0.0)

        if "mixed" not in args.skip and write_max:
            rate = int(min(write_max * 0.8, 2000))
            results["write_during_read"] = rate
            await writer.start(max(rate, 10))
            await writer.set_rate(max(rate, 10))
            await asyncio.sleep(3)
            try:
                results["read_under_write"] = await read_steps(
                    client, workload, [r for r in args.read_rates if r <= 400], read_duration,
                    f"Читання під час запису {rate} док/с")
            finally:
                await writer.stop()

        if "funnel" not in args.skip:
            results["funnel"] = await funnel(client, workload, settings, write_max, 5 if args.quick else 8)

    def first_overload(rows):
        return next((r["target_rps"] for r in rows if r.get("overloaded")), None)
    results["read_saturation_rps"] = first_overload(results.get("read", []))
    results["write_saturation_rps"] = first_overload(results.get("write", []))
    results["read_under_write_saturation_rps"] = first_overload(results.get("read_under_write", []))

    (OUT / "results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    plots(results)
    print(f"\nПерше перевантаження: читання - {results['read_saturation_rps'] or 'не досягнуто'} RPS, "
          f"запис - {results['write_saturation_rps'] or 'не досягнуто'} док/с, "
          f"читання під час запису - {results['read_under_write_saturation_rps'] or 'не досягнуто'} RPS")
    print(f"Результати: {OUT}")


if __name__ == "__main__":
    import logging
    logging.getLogger("neo4j").setLevel(logging.CRITICAL)
    if sys.platform == "win32":      # без шуму ConnectionResetError від ProactorEventLoop
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
