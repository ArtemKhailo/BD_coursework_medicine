"""Живий потік журналу: кожен новий запис передається клієнту одразу після появи."""
from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import asdict

from app.application.dto.logs import LogRecordDto
from app.application.ports.inbound.stream_logs import StreamLogs
from app.domain.ports.outbound import LogStore


class StreamLogsHandler(StreamLogs):
    def __init__(self, store: LogStore) -> None:
        self._store = store

    async def stream(self, min_level: str = "DEBUG") -> AsyncIterator[LogRecordDto]:
        async for record in self._store.follow(min_level):
            yield LogRecordDto(**asdict(record))
