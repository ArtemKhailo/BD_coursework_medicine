"""Вхідний порт: читання і зміна рівня логування без перезапуску."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.application.dto.logs import LogLevelDto


class SetLogLevel(ABC):
    @abstractmethod
    async def current(self) -> LogLevelDto: ...

    @abstractmethod
    async def handle(self, command: LogLevelDto) -> LogLevelDto: ...
