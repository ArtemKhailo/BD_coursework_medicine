"""REST: статистика каталогу, зібрана з усіх шард за схемою map-reduce (етап 14)."""
from __future__ import annotations

from datetime import date
from typing import Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import ValidationError

from app.application.dto.analytics import ShardStatsQuery, ShardStatsResult
from app.application.dto.sales import SalesStatsQuery, SalesStatsResult
from app.application.ports.inbound.get_sales_stats import GetSalesStats
from app.application.ports.inbound.get_shard_stats import GetShardStats


class AnalyticsController:
    def __init__(self, get_shard_stats: GetShardStats,
                 get_sales_stats: GetSalesStats | None = None) -> None:
        self._get_shard_stats = get_shard_stats
        self._get_sales_stats = get_sales_stats
        self.router = APIRouter(prefix="/api/analytics", tags=["analytics"])
        self.router.add_api_route("/stats", self.stats, methods=["GET"],
                                  response_model=ShardStatsResult)
        self.router.add_api_route("/sales", self.sales, methods=["GET"],
                                  response_model=SalesStatsResult)

    async def stats(
        self,
        group_by: Literal["manufacturer", "therapeutic_class"] = Query(
            "manufacturer", description="Поле групування"),
        in_stock: bool | None = None,
        is_prescription: bool | None = None,
    ) -> ShardStatsResult:
        """GET /api/analytics/stats?group_by=manufacturer&in_stock=true"""
        return await self._get_shard_stats.handle(ShardStatsQuery(
            group_by=group_by, in_stock=in_stock, is_prescription=is_prescription,
        ))

    async def sales(
        self,
        group_by: Literal["day", "therapeutic_class", "manufacturer"] = Query(
            "day", description="Групування: за днями, класом або виробником"),
        date_from: date | None = Query(None, description="Перший день діапазону, РРРР-ММ-ДД"),
        date_to: date | None = Query(None, description="Останній день діапазону (включно)"),
    ) -> SalesStatsResult:
        """GET /api/analytics/sales?group_by=day&date_from=2026-11-01&date_to=2026-11-30"""
        if self._get_sales_stats is None:
            raise HTTPException(status_code=501, detail="Статистику продажів не підключено")
        try:
            query = SalesStatsQuery(group_by=group_by, date_from=date_from, date_to=date_to)
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail="date_from не може бути пізніше за date_to") from exc
        return await self._get_sales_stats.handle(query)
