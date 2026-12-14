"""Вхідний порт: статистика продажів за датами, зібрана з усіх шард за схемою map-reduce."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.application.dto.sales import SalesStatsQuery, SalesStatsResult


class GetSalesStats(ABC):
    @abstractmethod
    async def handle(self, query: SalesStatsQuery) -> SalesStatsResult: ...
