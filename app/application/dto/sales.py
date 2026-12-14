"""DTO статистики продажів: GET /api/analytics/sales."""
from __future__ import annotations

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field, model_validator

from app.application.dto.analytics import NativeAggregationDto


class SalesStatsQuery(BaseModel):
    group_by: Literal["day", "therapeutic_class", "manufacturer"] = "day"
    date_from: date | None = None
    date_to: date | None = None

    @model_validator(mode="after")
    def _check_range(self) -> "SalesStatsQuery":
        if self.date_from and self.date_to and self.date_from > self.date_to:
            raise ValueError("date_from не може бути пізніше за date_to")
        return self


class SalesStatsDto(BaseModel):
    key: str
    orders: int
    units: int
    revenue: float
    avg_check: float
    avg_unit_price: float
    min_price: float
    max_price: float
    top_class: str | None = None
    top_class_revenue: float = 0.0
    shards: list[str] = Field(default_factory=list)


class SalesPartialDto(BaseModel):
    key: str
    sub_key: str | None = None
    orders: int
    units: int
    revenue: float


class SalesShardDto(BaseModel):
    shard: str
    orders: int
    elapsed_ms: float
    targeted: list[str] = Field(default_factory=list)
    groups: int                                    # скільки часткових груп повернула шарда
    top: list[SalesPartialDto] = Field(default_factory=list)


class SalesStatsResult(BaseModel):
    group_by: str
    date_from: date | None = None
    date_to: date | None = None
    sharded: bool
    total_orders: int
    total_units: int
    total_revenue: float
    map_reduce_ms: float
    lookup_ms: float = 0.0
    map_ms: float = 0.0
    reduce_ms: float = 0.0
    matches_native: bool | None
    groups: list[SalesStatsDto] = Field(default_factory=list)
    shards: list[SalesShardDto] = Field(default_factory=list)
    native: NativeAggregationDto | None = None
    complete: bool = True              # False - частина шард недоступна (етап 21)
    unavailable_shards: list[str] = Field(default_factory=list)
