"""Вихідний порт: журнал застосунку - пошук, живий потік і рівень логування (етап 19)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator

from app.domain.entities.log_record import LogRecord


class LogStore(ABC):
    @abstractmethod
    def search(self, min_level: str = "DEBUG", text: str | None = None,
               logger: str | None = None, limit: int = 200) -> list[LogRecord]:
        """Останні записи не нижче min_level, що містять text (без урахування регістру)."""

    @abstractmethod
    def follow(self, min_level: str = "DEBUG") -> AsyncIterator[LogRecord]:
        """Нові записи в міру появи (асинхронний генератор)."""

    @abstractmethod
    def size(self) -> int:
        """Скільки записів зараз зберігається."""

    @abstractmethod
    def get_level(self) -> str: ...

    @abstractmethod
    def set_level(self, level: str) -> None:
        """Змінює рівень логування застосунку без перезапуску."""
