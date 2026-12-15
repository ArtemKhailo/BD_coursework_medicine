"""Генератор навантаження (шлях А методички: заздалегідь підготовлені дані).

Читає prepared/medicines.jsonl по колу і віддає документи пакетами з потрібною швидкістю.
Кожна копія отримує новий medicine_id, тому даних вистачає на скільки завгодно часу
(222 825 рядків файлу - це лише ~45 с запису на 5000 док/с). Якщо файлу немає,
документи складаються зі словника (синтетичний режим).

Швидкість (10..5000 док/с) береться з Redis (ключ config:rate) перед кожним пакетом, тому
зміна слайдера в UI діє одразу. Пакетів ~10 на секунду: розмір пакета = швидкість / 10.

Окремий процес без UI: python -m workers.load_runner --rate 1000.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.application.constants import RATE_KEY
from app.domain.ports.outbound import CacheStore, QueuePublisher

logger = logging.getLogger(__name__)

MIN_RATE, MAX_RATE = 10, 5000
BATCHES_PER_SECOND = 10

_CLASSES = ["anti infectives", "pain analgesics", "cardiac", "neuro cns", "gastro intestinal",
            "respiratory", "derma", "anti diabetic", "vitamins minerals nutrients", "ophthal"]
_WORDS = ["tablet", "syrup", "capsule", "injection", "cream", "forte", "plus", "duo", "sr", "md"]
_EFFECTS = ["nausea", "headache", "dizziness", "diarrhea", "rash", "sleepiness", "vomiting"]


class LoadGenerator:
    def __init__(self, publisher: QueuePublisher, cache: CacheStore,
                 prepared_dir: Path = Path("prepared"), batch_size: int = 500,
                 default_rate: int = 100, rate_key: str = RATE_KEY) -> None:
        self._publisher = publisher
        self._cache = cache
        self._prepared_dir = prepared_dir
        self._batch_size = batch_size        # верхня межа розміру пакета
        self._default_rate = default_rate
        self._rate_key = rate_key
        self._rate = default_rate
        self._running = False
        self.generated = 0
        self.copy = 0                        # скільки разів пройдено файл

    @property
    def source(self) -> str:
        path = self._prepared_dir / "medicines.jsonl"
        return str(path) if path.exists() else "синтетичні документи (prepared/medicines.jsonl не знайдено)"

    def _file_documents(self, path: Path) -> Iterator[dict[str, Any]]:
        while True:
            self.copy += 1
            with path.open(encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        doc = json.loads(line)
                        doc["medicine_id"] = str(uuid4())
                        yield doc

    @staticmethod
    def _synthetic_documents() -> Iterator[dict[str, Any]]:
        rng = random.Random(42)
        n = 0
        while True:
            n += 1
            yield {
                "medicine_id": str(uuid4()), "source_id": n,
                "name": f"{rng.choice(_WORDS)} {rng.randint(5, 999)} {rng.choice(_WORDS)}",
                "therapeutic_class": rng.choice(_CLASSES),
                "is_habit_forming": rng.random() < 0.05, "is_prescription": rng.random() < 0.5,
                "manufacturer": f"Lab {rng.randint(1, 40)}", "price": round(rng.uniform(50, 1500), 2),
                "in_stock": rng.random() < 0.85, "uses": [], "substitutes": [],
                "side_effects": rng.sample(_EFFECTS, 2),
            }

    def iter_documents(self) -> Iterator[dict[str, Any]]:
        path = self._prepared_dir / "medicines.jsonl"
        return self._file_documents(path) if path.exists() else self._synthetic_documents()

    def iter_batches(self, size: int | None = None) -> Iterator[list[dict[str, Any]]]:
        """Пакети по size (або batch_size) документів; потік не закінчується."""
        documents = self.iter_documents()
        while True:
            n = size or self._batch_size
            yield [next(documents) for _ in range(n)]

    async def read_rate(self) -> int:
        """Поточна швидкість із Redis (10..5000 док/с). Якщо Redis недоступний або ключа
        немає - остання відома швидкість."""
        try:
            value = await self._cache.get(self._rate_key)
        except Exception:  # noqa: BLE001 - Redis недоступний: працюємо зі старою швидкістю
            return self._rate
        if value:
            self._rate = max(MIN_RATE, min(MAX_RATE, int(value)))
        return self._rate

    def batch_for(self, rate: int) -> int:
        return max(1, min(self._batch_size, rate // BATCHES_PER_SECOND))

    @staticmethod
    def compute_delay(rate: int, batch_size: int) -> float:
        """Пауза між пакетами (с), щоб тримати rate док/с."""
        return batch_size / max(rate, 1)

    async def run(self) -> None:
        """Цикл: read_rate -> пакет -> publish_batch -> пауза. publish_batch чекає, якщо
        черга повна, тож при повільному записі генератор сам сповільнюється."""
        self._running = True
        documents = self.iter_documents()
        logger.info("Генератор запущено, джерело: %s", self.source)
        while self._running:
            started = time.perf_counter()
            rate = await self.read_rate()
            size = self.batch_for(rate)
            batch = [next(documents) for _ in range(size)]
            await self._publisher.publish_batch(batch)
            self.generated += size
            delay = self.compute_delay(rate, size) - (time.perf_counter() - started)
            if delay > 0:
                await asyncio.sleep(delay)
        logger.info("Генератор зупинено, створено %d документів", self.generated)

    def stop(self) -> None:
        self._running = False
