"""Вхідний порт: пошук у журналі застосунку."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.application.dto.logs import LogsQuery, LogsResult


class SearchLogs(ABC):
    @abstractmethod
    async def handle(self, query: LogsQuery) -> LogsResult: ...
