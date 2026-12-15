"""Обмежена черга в пам'яті між генератором і записувачами (замість RabbitMQ).

Черга має фіксовану місткість (load.queue_max пакетів). Коли записувачі не встигають,
publish_batch чекає на вільне місце: генератор сповільнюється сам (зворотний тиск),
пам'ять не росте, а пакети не губляться. Після зупинки процесу вміст черги втрачається,
тому сюди потрапляють лише згенеровані демонстраційні дані.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from app.domain.ports.outbound.queue_publisher import QueuePublisher

logger = logging.getLogger(__name__)

RETRY_DELAY_SECONDS = 1.0


class MemoryQueueAdapter(QueuePublisher):
    def __init__(self, maxsize: int = 50) -> None:
        self._queue: asyncio.Queue[list[dict[str, Any]]] = asyncio.Queue(maxsize=maxsize)
        self._maxsize = maxsize
        self.failed_batches = 0

    @property
    def size(self) -> int:
        return self._queue.qsize()

    @property
    def maxsize(self) -> int:
        return self._maxsize

    async def publish_batch(self, documents: list[dict[str, Any]]) -> None:
        """Чекає, доки в черзі з'явиться місце (зворотний тиск на генератор)."""
        await self._queue.put(documents)

    def clear(self) -> int:
        """Викидає пакети, що ще не записані (кнопка «Очистити»). Повертає їх кількість."""
        dropped = 0
        while not self._queue.empty():
            self._queue.get_nowait()
            self._queue.task_done()
            dropped += 1
        return dropped

    async def consume(self, callback: Callable[[list[dict[str, Any]]], Awaitable[None]]) -> None:
        """Безкінечний цикл споживача. Пакет із помилкою повторюється один раз через 1 с
        (наприклад, поки mongos обирає новий primary); якщо й тоді не вдалося - рахується
        як втрачений і пишеться в журнал ERROR."""
        while True:
            batch = await self._queue.get()
            try:
                try:
                    await callback(batch)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Пакет із %d документів не записано (%s), повтор через %.0f с",
                                   len(batch), str(exc).split(",")[0], RETRY_DELAY_SECONDS)
                    await asyncio.sleep(RETRY_DELAY_SECONDS)
                    try:
                        await callback(batch)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc2:  # noqa: BLE001
                        self.failed_batches += 1
                        logger.error("Пакет із %d документів втрачено після повтору: %s",
                                     len(batch), str(exc2).split(",")[0])
            finally:
                self._queue.task_done()
