"""Налаштування логування (етап 19): рівень, файл і рівні бібліотек беруться з config.yaml.

Куди пишуться записи:
  * консоль (stderr) - як і раніше видно у вікні uvicorn;
  * файл logs/app.log з ротацією (RotatingFileHandler);
  * кільцевий буфер у пам'яті (MemoryLogStore) - для пошуку і живого перегляду у вкладці «Логи».

Рівні (вимоги методички):
  ERROR   - збої: необроблений виняток у запиті, недоступна база;
  WARNING - те, що має насторожити: повільний запит, недоступний кеш, відповідь 5xx;
  INFO    - корисна статистика: оброблений URL і статус, пошуковий запит і результат,
            скільки документів записано;
  DEBUG   - деталі для розробника: кожна команда MongoDB з адресою вузла і часом,
            час Redis, Elasticsearch і кожної шарди в map-reduce.
"""
from __future__ import annotations

import asyncio
import contextvars
import logging
import threading
from collections import deque
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

from app.domain.entities.log_record import LOG_LEVELS, LogRecord, level_rank
from app.domain.ports.outbound.log_store import LogStore
from app.infrastructure.settings import LoggingSettings

FORMAT = "%(asctime)s %(levelname)-7s %(name)s [%(request_id)s] %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
HANDLER_TAG = "_medicine_handler"      # позначка наших обробників для повторного виклику

# Ідентифікатор поточного HTTP-запиту; встановлює RequestLoggingMiddleware.
request_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)


class RequestIdFilter(logging.Filter):
    """Додає до кожного запису request_id, щоб усі рядки одного запиту можна було зібрати."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_var.get() or "-"
        return True


class MemoryLogStore(logging.Handler, LogStore):
    """Останні N записів у пам'яті + підписники живого потоку.

    emit() може викликатися з будь-якого потоку (наприклад, із пулу потоків),
    тому записи до черг підписників передаються через loop.call_soon_threadsafe.
    """

    def __init__(self, capacity: int = 5000) -> None:
        logging.Handler.__init__(self)
        self._records: deque[LogRecord] = deque(maxlen=capacity)
        self._seq = 0
        self._lock = threading.Lock()
        self._subscribers: set[tuple[asyncio.AbstractEventLoop, asyncio.Queue, int]] = set()

    # --- logging.Handler ---
    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = record.getMessage()
            if record.exc_info and record.exc_info[0] is not None:
                message += "\n" + logging.Formatter().formatException(record.exc_info)
            level = "ERROR" if record.levelname == "CRITICAL" else record.levelname
            request_id = getattr(record, "request_id", "-")
            with self._lock:
                self._seq += 1
                item = LogRecord(
                    seq=self._seq,
                    time=datetime.fromtimestamp(record.created, tz=timezone.utc),
                    level=level,
                    logger=record.name,
                    message=message,
                    request_id=None if request_id == "-" else request_id,
                )
                self._records.append(item)
                subscribers = list(self._subscribers)
            rank = level_rank(level) if level in LOG_LEVELS else 0
            for loop, queue, min_rank in subscribers:
                if rank >= min_rank and not loop.is_closed():
                    loop.call_soon_threadsafe(self._offer, queue, item)
        except Exception:  # noqa: BLE001 - журнал не має ламати застосунок
            self.handleError(record)

    @staticmethod
    def _offer(queue: asyncio.Queue, item: LogRecord) -> None:
        if not queue.full():          # повільний клієнт втрачає рядки, а не гальмує сервер
            queue.put_nowait(item)

    # --- LogStore ---
    def search(self, min_level: str = "DEBUG", text: str | None = None,
               logger: str | None = None, limit: int = 200) -> list[LogRecord]:
        min_rank = level_rank(min_level)
        needle = (text or "").strip().lower()
        with self._lock:
            records = list(self._records)
        result = [
            r for r in records
            if level_rank(r.level) >= min_rank
            and (not logger or r.logger.startswith(logger))
            and (not needle or needle in r.message.lower() or needle in r.logger.lower()
                 or needle == (r.request_id or ""))
        ]
        return result[-limit:]

    async def follow(self, min_level: str = "DEBUG") -> AsyncIterator[LogRecord]:
        queue: asyncio.Queue[LogRecord] = asyncio.Queue(maxsize=1000)
        subscriber = (asyncio.get_running_loop(), queue, level_rank(min_level))
        with self._lock:
            self._subscribers.add(subscriber)
        try:
            while True:
                yield await queue.get()
        finally:
            with self._lock:
                self._subscribers.discard(subscriber)

    def size(self) -> int:
        return len(self._records)

    def get_level(self) -> str:
        return logging.getLevelName(logging.getLogger().level)

    def set_level(self, level: str) -> None:
        level = level.upper()
        if level not in LOG_LEVELS:
            raise ValueError(f"Невідомий рівень логування: {level}")
        logging.getLogger().setLevel(level)


def setup_logging(settings: LoggingSettings) -> MemoryLogStore:
    """Підключає logging з рівнем ERROR / WARNING / INFO / DEBUG і єдиним форматом.

    Повторний виклик (наприклад, другий Container у тестах) замінює наші обробники,
    а не додає ще одні, тож рядки не дублюються.
    """
    level = settings.level.upper()
    if level not in LOG_LEVELS:
        raise ValueError(f"logging.level: очікується один з {LOG_LEVELS}, отримано {settings.level!r}")

    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, HANDLER_TAG, False):
            root.removeHandler(handler)
            handler.close()

    formatter = logging.Formatter(FORMAT, DATE_FORMAT)
    request_filter = RequestIdFilter()

    console = logging.StreamHandler()
    store = MemoryLogStore(settings.buffer_size)
    handlers: list[logging.Handler] = [console, store]
    if settings.file:
        path = Path(settings.file)
        path.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(RotatingFileHandler(path, maxBytes=settings.max_bytes,
                                            backupCount=settings.backup_count, encoding="utf-8"))
    for handler in handlers:
        handler.setFormatter(formatter)
        handler.addFilter(request_filter)
        setattr(handler, HANDLER_TAG, True)
        root.addHandler(handler)

    root.setLevel(level)
    for name, logger_level in settings.loggers.items():
        logging.getLogger(name).setLevel(str(logger_level).upper())
    return store
