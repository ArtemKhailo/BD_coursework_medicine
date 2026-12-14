"""Зміна рівня логування під час роботи. Значення з config.yaml діє до перезапуску."""
from __future__ import annotations

import logging

from app.application.dto.logs import LogLevelDto
from app.application.ports.inbound.set_log_level import SetLogLevel
from app.domain.entities.log_record import level_rank
from app.domain.ports.outbound import LogStore

logger = logging.getLogger(__name__)


class SetLogLevelHandler(SetLogLevel):
    def __init__(self, store: LogStore) -> None:
        self._store = store

    async def current(self) -> LogLevelDto:
        return LogLevelDto(level=self._store.get_level())

    async def handle(self, command: LogLevelDto) -> LogLevelDto:
        previous = self._store.get_level()
        # Запис про зміну має потрапити в журнал: при підвищенні рівня (INFO -> ERROR) пишемо
        # до зміни, при зниженні (ERROR -> DEBUG) - після неї.
        raising = level_rank(command.level) > level_rank(previous)
        if raising:
            logger.warning("Рівень логування змінено: %s -> %s", previous, command.level)
        self._store.set_level(command.level)
        if not raising:
            logger.warning("Рівень логування змінено: %s -> %s", previous, command.level)
        return LogLevelDto(level=self._store.get_level())
