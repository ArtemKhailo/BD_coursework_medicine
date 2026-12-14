"""DEBUG-трасування MongoDB (етап 19): кожна команда з адресою вузла і часом відповіді.

Слухач підключається до AsyncMongoClient (event_listeners). Поки рівень логера вищий
за DEBUG, колбеки лише перевіряють рівень і нічого не форматують.
Адреса вузла - це mongos (127.0.0.1:27017) або, на Atlas, конкретний вузол replica set.
Час кожної шарди окремо пишуть обробники map-reduce (GetShardStatsHandler, GetSalesStatsHandler).
"""
from __future__ import annotations

import logging

from pymongo import monitoring

logger = logging.getLogger("app.db.mongo")

# Службові команди драйвера (перевірка з'єднання, сесії), які лише засмічують журнал.
SKIP = {"hello", "ismaster", "isMaster", "ping", "endSessions", "saslStart", "saslContinue",
        "buildInfo", "getMore", "killCursors"}


def _target(event) -> str:
    """Назва колекції з тексту команди: {"find": "medicines", ...} -> medicine.medicines."""
    value = event.command.get(event.command_name) if hasattr(event, "command") else None
    return f"{event.database_name}.{value}" if isinstance(value, str) else event.database_name


class MongoCommandLogger(monitoring.CommandListener):
    def __init__(self) -> None:
        self._targets: dict[int, str] = {}

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.command_name in SKIP or not logger.isEnabledFor(logging.DEBUG):
            return
        self._targets[event.request_id] = _target(event)

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        target = self._targets.pop(event.request_id, None)
        if target is None:
            return
        host, port = event.connection_id
        logger.debug("%s %s -> %s:%s, %.1f мс", event.command_name, target, host, port,
                     event.duration_micros / 1000)

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        target = self._targets.pop(event.request_id, None) or event.database_name
        if event.command_name in SKIP:
            return
        host, port = event.connection_id
        logger.warning("%s %s -> %s:%s не вдалося (%.1f мс): %s", event.command_name, target,
                       host, port, event.duration_micros / 1000, event.failure.get("errmsg", event.failure))
