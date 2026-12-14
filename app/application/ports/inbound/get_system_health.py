"""Вхідний порт: стан усіх компонентів системи з наслідками збоїв (етап 21)."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.application.dto.system import SystemHealthDto


class GetSystemHealth(ABC):
    @abstractmethod
    async def handle(self) -> SystemHealthDto: ...
