"""Вихідний порт: колекція, у яку пише генератор навантаження (адаптер: MongoDB).

Генератор пише не в основний каталог, а в окрему шардовану колекцію, щоб демонстрація
швидкості не змінювала medicines і пошуковий індекс.
"""
from __future__ import annotations

from abc import ABC, abstractmethod


class LoadTarget(ABC):
    @abstractmethod
    async def prepare(self) -> None:
        """Створює і шардує колекцію, якщо її ще немає."""

    @abstractmethod
    async def count(self) -> int:
        """Скільки документів зараз зберігається в колекції (звернення до БД)."""

    @abstractmethod
    async def reset(self) -> None:
        """Видаляє колекцію і створює її наново (кнопка «Очистити»)."""
