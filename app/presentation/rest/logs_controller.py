"""REST і SSE: журнал застосунку (етап 19).

GET /api/logs                 - останні записи з фільтром за рівнем, текстом і логером;
GET /api/logs/stream          - нові записи в реальному часі (Server-Sent Events, рядок за рядком);
GET /api/logs/level           - поточний рівень логування;
PUT /api/logs/level           - змінити рівень без перезапуску ({"level": "DEBUG"}).
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from app.application.dto.logs import Level, LogLevelDto, LogsQuery, LogsResult
from app.application.ports.inbound.search_logs import SearchLogs
from app.application.ports.inbound.set_log_level import SetLogLevel
from app.application.ports.inbound.stream_logs import StreamLogs

HEARTBEAT_SECONDS = 15.0     # коментар-«пульс», щоб проксі й браузер не закривали з'єднання


class LogsController:
    def __init__(self, search_logs: SearchLogs, stream_logs: StreamLogs,
                 set_log_level: SetLogLevel) -> None:
        self._search = search_logs
        self._stream = stream_logs
        self._level = set_log_level
        self.router = APIRouter(prefix="/api/logs", tags=["logs"])
        self.router.add_api_route("", self.search, methods=["GET"], response_model=LogsResult)
        self.router.add_api_route("/stream", self.stream, methods=["GET"])
        self.router.add_api_route("/level", self.get_level, methods=["GET"], response_model=LogLevelDto)
        self.router.add_api_route("/level", self.set_level, methods=["PUT"], response_model=LogLevelDto)

    async def search(
        self,
        level: Level = Query("DEBUG", description="Показати цей рівень і важливіші"),
        q: str | None = Query(None, description="Текст, назва логера або request_id"),
        logger: str | None = Query(None, description="Префікс назви логера, наприклад app.http"),
        limit: int = Query(200, ge=1, le=2000),
    ) -> LogsResult:
        return await self._search.handle(LogsQuery(min_level=level, text=q, logger=logger, limit=limit))

    async def get_level(self) -> LogLevelDto:
        return await self._level.current()

    async def set_level(self, body: LogLevelDto) -> LogLevelDto:
        return await self._level.handle(body)

    async def events(self, request: Request, level: str) -> AsyncIterator[str]:
        """Кожен запис - окрема подія 'data: {...}\\n\\n'; браузер дописує її рядком у вікно."""
        records = self._stream.stream(level).__aiter__()
        pending = asyncio.ensure_future(records.__anext__())
        try:
            while not await request.is_disconnected():
                done, _ = await asyncio.wait({pending}, timeout=HEARTBEAT_SECONDS)
                if not done:
                    yield ": ping\n\n"
                    continue
                record = pending.result()
                yield f"id: {record.seq}\ndata: {record.model_dump_json()}\n\n"
                pending = asyncio.ensure_future(records.__anext__())
        finally:
            # Клієнт закрив вкладку: спершу дочекатися скасування очікування, потім закрити потік
            pending.cancel()
            try:
                await pending
            except (asyncio.CancelledError, StopAsyncIteration):
                pass
            await records.aclose()

    async def stream(self, request: Request,
                     level: Level = Query("DEBUG", description="Мінімальний рівень")) -> StreamingResponse:
        return StreamingResponse(self.events(request, level), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
