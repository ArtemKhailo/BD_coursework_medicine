"""Вихідний порт: фонові процеси навантаження (реалізація: workers.load_runner.LoadRunner)."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.domain.entities.load_status import LoadStatus


class LoadDriver(ABC):
    @abstractmethod
    def status(self) -> LoadStatus:
        """Лічильники генератора, черги і читача (без звернення до БД)."""

    @abstractmethod
    async def configure(self, write_enabled: bool | None = None, write_rate: int | None = None,
                        read_enabled: bool | None = None, read_rate: int | None = None) -> None:
        """None - параметр не змінюється."""

    @abstractmethod
    async def reset(self) -> None:
        """Зупиняє запис, очищає чергу і колекцію генератора."""
