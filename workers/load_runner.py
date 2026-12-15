"""Фонові процеси навантаження: генератор -> обмежена черга -> записувачі, і фоновий читач.

Усе працює як задачі asyncio в процесі застосунку: вмикання і вимикання з UI не
перезапускає сервер. Швидкість запису генератор читає з Redis (config:rate), її змінює
ControlLoadHandler; швидкість читання зберігається тут.

Без UI: python -m workers.load_runner --rate 1000 [--read 50]
"""
from __future__ import annotations

import argparse
import asyncio
import logging
from typing import Protocol

from app.domain.entities.load_status import LoadStatus
from app.domain.ports.outbound import LoadDriver, LoadTarget
from workers.generator import LoadGenerator
from workers.ingest_worker import BatchSource, IngestWorker
from workers.reader import ShadowReader

logger = logging.getLogger(__name__)


class BoundedQueue(BatchSource, Protocol):
    size: int
    maxsize: int
    failed_batches: int

    def clear(self) -> int: ...


class LoadRunner(LoadDriver):
    def __init__(self, generator: LoadGenerator, writers: list[IngestWorker], queue: BoundedQueue,
                 reader: ShadowReader, target: LoadTarget, write_rate: int = 100) -> None:
        self._generator = generator
        self._writers = writers
        self._queue = queue
        self._reader = reader
        self._target = target
        self._write_rate = write_rate
        self._generator_task: asyncio.Task | None = None
        self._writer_tasks: list[asyncio.Task] = []
        self._reader_task: asyncio.Task | None = None

    @property
    def writing(self) -> bool:
        return self._generator_task is not None and not self._generator_task.done()

    @property
    def reading(self) -> bool:
        return self._reader_task is not None and not self._reader_task.done()

    def status(self) -> LoadStatus:
        reads_per_sec, avg_ms, p95_ms = self._reader.window()
        total = self._reader.total
        return LoadStatus(
            write_enabled=self.writing,
            write_rate=self._write_rate,
            generated=self._generator.generated,
            write_errors=self._queue.failed_batches,
            queue_size=self._queue.size,
            queue_max=self._queue.maxsize,
            read_enabled=self.reading,
            read_rate=self._reader.rate,
            reads_per_sec=reads_per_sec,
            read_latency_avg_ms=round(avg_ms, 1),
            read_latency_p95_ms=round(p95_ms, 1),
            read_repeat_ratio=round(self._reader.repeats / total, 3) if total else 0.0,
            read_errors=self._reader.errors,
            read_total=total,
            source=self._generator.source,
        )

    async def _start_writing(self) -> None:
        await self._target.prepare()
        if not self._writer_tasks:
            self._writer_tasks = [asyncio.create_task(w.run()) for w in self._writers]
        self._generator_task = asyncio.create_task(self._generator.run())
        logger.info("Запис увімкнено: %d док/с, %d записувачів", self._write_rate, len(self._writers))

    async def _stop_writing(self) -> None:
        self._generator.stop()
        if self._generator_task is not None:
            self._generator_task.cancel()
            await asyncio.gather(self._generator_task, return_exceptions=True)
            self._generator_task = None
        logger.info("Запис вимкнено, у черзі лишилось %d пакетів (будуть дописані)", self._queue.size)

    async def _stop_reading(self) -> None:
        self._reader.stop()
        if self._reader_task is not None:
            self._reader_task.cancel()
            await asyncio.gather(self._reader_task, return_exceptions=True)
            self._reader_task = None

    async def configure(self, write_enabled: bool | None = None, write_rate: int | None = None,
                        read_enabled: bool | None = None, read_rate: int | None = None) -> None:
        if write_rate is not None:
            self._write_rate = write_rate
        if read_rate is not None:
            self._reader.rate = read_rate
        if write_enabled is True and not self.writing:
            await self._start_writing()
        elif write_enabled is False and self.writing:
            await self._stop_writing()
        if read_enabled is True and not self.reading:
            self._reader_task = asyncio.create_task(self._reader.run())
        elif read_enabled is False and self.reading:
            await self._stop_reading()

    async def reset(self) -> None:
        if self.writing:
            await self._stop_writing()
        dropped = self._queue.clear()
        await self._target.reset()
        self._generator.generated = 0
        logger.info("Колекцію генератора очищено, з черги викинуто %d пакетів", dropped)

    async def close(self) -> None:
        self._generator.stop()
        self._reader.stop()
        tasks = [t for t in (self._generator_task, self._reader_task, *self._writer_tasks) if t]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def build_load_runner(container) -> LoadRunner:
    """Збирає генератор, записувачів і читача з адаптерів і обробників Container."""
    settings = container.settings.load
    prepared = container.prepared_dir
    queue = container.load_queue
    ingest = container.stream_ingest_handler()
    generator = LoadGenerator(queue, container.cache, prepared, settings.max_batch, settings.default_rate)
    writers = [IngestWorker(ingest, queue) for _ in range(max(1, settings.writers))]
    reader = ShadowReader(container.get_medicine_card_handler(), container.search_medicines_handler(),
                          container.list_medicines_handler(), prepared, settings.read_rate,
                          settings.read_max_in_flight)
    return LoadRunner(generator, writers, queue, reader, container.stream_target, settings.default_rate)


async def main() -> None:
    """Генератор, записувачі і (за потреби) читач без вебінтерфейсу."""
    from app.application.dto.monitoring import LoadSettingsDto
    from app.infrastructure.config import load_settings
    from app.infrastructure.config.container import Container

    parser = argparse.ArgumentParser(description="Навантаження без UI")
    parser.add_argument("--rate", type=int, default=100, help="запис, док/с (10..5000)")
    parser.add_argument("--read", type=int, default=0, help="читання, запитів/с (0 - вимкнено)")
    args = parser.parse_args()

    container = Container(load_settings("config.yaml"))
    await container.start()
    runner = build_load_runner(container)
    control = container.control_load_handler(runner)
    try:
        await control.apply(LoadSettingsDto(write_enabled=True, write_rate=args.rate,
                                             read_enabled=args.read > 0, read_rate=args.read or None))
        while True:
            await asyncio.sleep(5)
            stats = await container.get_stats_handler(control).handle()
            state = stats.load
            print(f"запис {stats.write_per_sec:.0f} док/с | у колекції {stats.stored} | "
                  f"черга {state.queue_size}/{state.queue_max} | читання {state.reads_per_sec:.0f}/с, "
                  f"p95 {state.read_latency_p95_ms:.0f} мс")
    finally:
        await runner.close()
        await container.close()


if __name__ == "__main__":
    asyncio.run(main())
