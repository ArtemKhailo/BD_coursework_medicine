"""Вихідний порт: перевірка стану одного сховища (етап 21)."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.domain.entities.system_health import ComponentHealth


class HealthProbe(ABC):
    @abstractmethod
    async def check(self) -> list[ComponentHealth]:
        """Стан компонентів сховища. Не кидає винятків: недоступність - це статус down."""
