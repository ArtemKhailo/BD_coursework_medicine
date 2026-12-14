"""REST: стан системи для вкладки «Стан системи» (етап 21). GET /api/system/health"""
from __future__ import annotations

from fastapi import APIRouter

from app.application.dto.system import SystemHealthDto
from app.application.ports.inbound.get_system_health import GetSystemHealth


class SystemController:
    def __init__(self, get_system_health: GetSystemHealth) -> None:
        self._health = get_system_health
        self.router = APIRouter(prefix="/api/system", tags=["system"])
        self.router.add_api_route("/health", self.health, methods=["GET"], response_model=SystemHealthDto)

    async def health(self) -> SystemHealthDto:
        return await self._health.handle()
