"""Фоновий читач («тіньове» читання): імітує користувачів, що читають каталог під час запису.

Суміш запитів: 40 % картка за id (MongoDB), 40 % повнотекстовий пошук (Redis -> Elasticsearch
-> MongoDB), 20 % фільтрація каталогу (MongoDB). Не більше 20 % запитів повторюють один із
попередніх (вимога методички): саме повтори пошуку дають влучання в кеш Redis.

Запити запускаються за розкладом (rate на секунду), не чекаючи завершення попередніх
(відкрита модель навантаження): якщо БД сповільнюється, затримка росте, а не падає
кількість запитів. Одночасно виконується не більше max_in_flight запитів.
"""
from __future__ import annotations

import asyncio
import csv
import logging
import random
import time
from collections import deque
from pathlib import Path
from uuid import UUID

from app.application.dto.medicine import MedicineListQuery
from app.application.dto.search import SearchQuery
from app.application.ports.inbound import GetMedicineCard, ListMedicines, SearchMedicines

logger = logging.getLogger(__name__)

REPEAT_SHARE = 0.2
WINDOW_SECONDS = 5.0
POOL_LIMIT = 2000
CLASSES = ["anti infectives", "pain analgesics", "cardiac", "neuro cns", "gastro intestinal",
           "respiratory", "derma", "anti diabetic", "vitamins minerals nutrients", "ophthal"]
FALLBACK_QUERIES = ["paracetamol", "headache", "bacterial infections", "fever", "cough",
                    "hypertension", "nausea", "diabetes", "allergy", "pain relief"]


class ShadowReader:
    def __init__(self, get_card: GetMedicineCard, search: SearchMedicines, list_medicines: ListMedicines,
                 prepared_dir: Path = Path("prepared"), rate: int = 20, max_in_flight: int = 200,
                 seed: int | None = None) -> None:
        self._get_card = get_card
        self._search = search
        self._list = list_medicines
        self._rng = random.Random(seed)
        self.rate = rate
        self._max_in_flight = max_in_flight
        self._in_flight = 0
        self._running = False
        self._queries = self._load_queries(prepared_dir)
        self._query_pos = 0
        self._ids: list[UUID] = []
        self._history: deque[tuple[str, object]] = deque(maxlen=200)
        self._samples: deque[tuple[float, float]] = deque()   # (час завершення, мс)
        self.total = 0
        self.repeats = 0
        self.errors = 0

    @staticmethod
    def _load_queries(prepared_dir: Path) -> list[str]:
        path = prepared_dir / "search_queries.csv"
        if not path.exists():
            return list(FALLBACK_QUERIES)
        with path.open(encoding="utf-8") as f:
            unique = list(dict.fromkeys(row["raw_query"] for row in csv.DictReader(f)))
        return unique or list(FALLBACK_QUERIES)

    # --- вибір наступного запиту ---
    def next_operation(self) -> tuple[str, object, bool]:
        """(вид, параметр, чи це повтор). Повтор - лише якщо є історія і частка повторів
        не перевищує 20 %."""
        if self._history and self.total and self.repeats / self.total < REPEAT_SHARE \
                and self._rng.random() < REPEAT_SHARE:
            kind, arg = self._rng.choice(self._history)
            return kind, arg, True
        roll = self._rng.random()
        if roll < 0.4 and self._ids:
            return "card", self._rng.choice(self._ids), False
        if roll < 0.8:
            query = self._queries[self._query_pos % len(self._queries)]
            self._query_pos += 1
            return "search", query, False
        return "list", (self._rng.choice(CLASSES), self._rng.randint(0, 100)), False

    async def _execute(self, kind: str, arg: object) -> None:
        if kind == "card":
            await self._get_card.handle(arg)
        elif kind == "search":
            await self._search.handle(SearchQuery(raw=str(arg), limit=10))
        else:
            therapeutic_class, offset = arg
            result = await self._list.handle(MedicineListQuery(
                therapeutic_class=therapeutic_class, offset=offset, limit=20))
            for item in result.items:
                if len(self._ids) < POOL_LIMIT:
                    self._ids.append(item.medicine_id)

    async def _one(self, kind: str, arg: object, repeat: bool) -> None:
        self._in_flight += 1
        started = time.perf_counter()
        try:
            await self._execute(kind, arg)
            ok = True
        except Exception:  # noqa: BLE001 - помилка рахується, читач працює далі
            self.errors += 1
            ok = False
        finally:
            self._in_flight -= 1
        now = time.monotonic()
        self.total += 1
        if repeat:
            self.repeats += 1
        if ok:
            self._history.append((kind, arg))
            self._samples.append((now, (time.perf_counter() - started) * 1000))

    async def warm_up(self) -> None:
        """Перший пул id для запитів «картка»: кілька сторінок каталогу різних класів."""
        for therapeutic_class in self._rng.sample(CLASSES, 3):
            try:
                await self._execute("list", (therapeutic_class, 0))
            except Exception:  # noqa: BLE001
                continue

    async def run(self) -> None:
        self._running = True
        await self.warm_up()
        logger.info("Фонове читання запущено: %d запитів/с", self.rate)
        tasks: set[asyncio.Task] = set()
        next_at = time.perf_counter()
        while self._running:
            if self._in_flight < self._max_in_flight:
                task = asyncio.create_task(self._one(*self.next_operation()))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
            next_at += 1.0 / max(self.rate, 1)
            delay = next_at - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
            elif delay < -1:          # відстали більш ніж на секунду - не наздоганяємо пачкою
                next_at = time.perf_counter()
                await asyncio.sleep(0)
        for task in list(tasks):
            task.cancel()
        logger.info("Фонове читання зупинено, виконано %d запитів", self.total)

    def stop(self) -> None:
        self._running = False

    def window(self) -> tuple[float, float, float]:
        """(запитів за останню секунду, середня і p95 затримка за останні 5 с, мс)."""
        now = time.monotonic()
        while self._samples and now - self._samples[0][0] > WINDOW_SECONDS:
            self._samples.popleft()
        if not self._samples:
            return 0.0, 0.0, 0.0
        last_second = sum(1 for t, _ in self._samples if now - t <= 1.0)
        values = sorted(ms for _, ms in self._samples)
        p95 = values[min(len(values) - 1, int(len(values) * 0.95))]
        return float(last_second), sum(values) / len(values), p95
