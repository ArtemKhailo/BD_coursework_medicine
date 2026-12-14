"""Вхідний порт: живий потік нових записів журналу (для Server-Sent Events)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator

from app.application.dto.logs import LogRecordDto


class StreamLogs(ABC):
    @abstractmethod
    def stream(self, min_level: str = "DEBUG") -> AsyncIterator[LogRecordDto]: ...
