"""Пошук у журналі: останні записи з фільтром за рівнем, текстом і логером."""
from __future__ import annotations

from dataclasses import asdict

from app.application.dto.logs import LogRecordDto, LogsQuery, LogsResult
from app.application.ports.inbound.search_logs import SearchLogs
from app.domain.ports.outbound import LogStore


class SearchLogsHandler(SearchLogs):
    def __init__(self, store: LogStore) -> None:
        self._store = store

    async def handle(self, query: LogsQuery) -> LogsResult:
        records = self._store.search(query.min_level, query.text, query.logger, query.limit)
        return LogsResult(
            level=self._store.get_level(),
            buffered=self._store.size(),
            records=[LogRecordDto(**asdict(r)) for r in records],
        )
