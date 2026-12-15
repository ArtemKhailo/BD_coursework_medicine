"""Статистика в реальному часі: SSE-потік (раз на секунду) і разовий знімок."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from app.application.dto.monitoring import StatsDto
from app.application.ports.inbound.get_stats import GetStats


class StatsStreamController:
    def __init__(self, get_stats: GetStats, interval_seconds: float = 1.0) -> None:
        self._get_stats = get_stats
        self._interval = interval_seconds
        self.router = APIRouter(prefix="/api", tags=["stats"])
        self.router.add_api_route("/stats", self.snapshot, methods=["GET"], response_model=StatsDto)
        self.router.add_api_route("/stream/stats", self.stream, methods=["GET"])

    async def snapshot(self) -> StatsDto:
        return await self._get_stats.handle()

    async def _events(self, request: Request | None = None) -> AsyncIterator[str]:
        """Кожну секунду: 'data: <StatsDto як JSON>\\n\\n' (формат Server-Sent Events)."""
        while request is None or not await request.is_disconnected():
            stats = await self._get_stats.handle()
            yield f"data: {stats.model_dump_json()}\n\n"
            await asyncio.sleep(self._interval)

    async def stream(self, request: Request) -> StreamingResponse:
        """GET /api/stream/stats, media_type='text/event-stream'."""
        return StreamingResponse(self._events(request), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
