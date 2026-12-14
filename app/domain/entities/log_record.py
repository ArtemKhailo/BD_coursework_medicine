"""Запис журналу застосунку (етап 19)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

# Рівні від найдокладнішого до найважливішого; WARNING і вище - те, що має насторожити.
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


def level_rank(level: str) -> int:
    """Позиція рівня в LOG_LEVELS; CRITICAL рахується як ERROR."""
    level = level.upper()
    if level == "CRITICAL":
        level = "ERROR"
    return LOG_LEVELS.index(level)


@dataclass(frozen=True)
class LogRecord:
    seq: int                       # наростаючий номер, щоб клієнт знав, що вже бачив
    time: datetime
    level: str
    logger: str
    message: str
    request_id: str | None = None  # пов'язує всі рядки одного HTTP-запиту
