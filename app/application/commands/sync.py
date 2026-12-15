"""Синхронізація похідних сховищ після запису в MongoDB (джерело істини).

MongoDB записується першою; Elasticsearch і Neo4j - після неї, паралельно, з одним
повтором. Якщо похідне сховище так і не оновилось, операція не відкочується (спільної
транзакції між трьома СУБД немає, етап 18): відповідь містить попередження, а запис
у журнал WARNING показує, що треба перебудувати (load_elastic.py / load_neo4j.py).
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

logger = logging.getLogger(__name__)

RETRY_DELAY_SECONDS = 0.5


async def _with_retry(name: str, action: Callable[[], Awaitable[object]]) -> str | None:
    for attempt in (1, 2):
        try:
            await action()
            return None
        except Exception as exc:  # noqa: BLE001 - причина потрапляє в попередження
            if attempt == 1:
                await asyncio.sleep(RETRY_DELAY_SECONDS)
                continue
            reason = str(exc).split("\n")[0][:120]
            logger.warning("Синхронізація %s не вдалася: %s", name, reason)
            return f"{name}: {reason}"
    return None


async def sync_stores(operation: str, actions: dict[str, Callable[[], Awaitable[object]]]) -> list[str]:
    """Виконує дії паралельно; повертає список попереджень (порожній - усе оновлено)."""
    results = await asyncio.gather(*(_with_retry(name, action) for name, action in actions.items()))
    warnings = [w for w in results if w]
    if not warnings:
        logger.info("%s: синхронізовано %s", operation, ", ".join(actions) or "-")
    return warnings
