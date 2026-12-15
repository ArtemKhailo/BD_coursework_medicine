"""Зміна цільової швидкості: запис ключа config:rate в Redis.

Генератор перечитує цей ключ перед кожним пакетом, тому нова швидкість діє за ~0,1 с
і однакова для всіх процесів генератора, якщо їх кілька.
"""
from __future__ import annotations

import logging

from app.application.constants import RATE_KEY
from app.application.dto.monitoring import RateConfigDto
from app.application.ports.inbound.configure_rate import ConfigureRate
from app.domain.ports.outbound import CacheStore

logger = logging.getLogger(__name__)


class ConfigureRateHandler(ConfigureRate):
    def __init__(self, cache: CacheStore) -> None:
        self._cache = cache

    async def handle(self, config: RateConfigDto) -> RateConfigDto:
        await self._cache.set(RATE_KEY, str(config.rate))
        logger.info("Швидкість генератора: %d док/с", config.rate)
        return config
