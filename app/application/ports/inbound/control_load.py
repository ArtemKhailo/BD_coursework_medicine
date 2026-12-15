"""Вхідний порт: керування генератором запису і фоновим читанням з UI."""
from __future__ import annotations

from abc import ABC, abstractmethod

from app.application.dto.monitoring import LoadSettingsDto, LoadStateDto


class ControlLoad(ABC):
    @abstractmethod
    def state(self) -> LoadStateDto:
        """Поточний стан і лічильники (без звернення до БД)."""

    @abstractmethod
    async def apply(self, settings: LoadSettingsDto) -> LoadStateDto:
        """Вмикає/вимикає запис і читання, змінює швидкості."""

    @abstractmethod
    async def reset(self) -> LoadStateDto:
        """Зупиняє запис і очищає колекцію генератора."""
