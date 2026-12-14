"""DTO стану системи: GET /api/system/health (етап 21)."""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class MemberHealthDto(BaseModel):
    host: str
    role: str
    ok: bool
    ping_ms: float | None = None


class ComponentHealthDto(BaseModel):
    name: str
    kind: str
    status: str                          # ok / degraded / down
    latency_ms: float | None = None
    detail: str = ""
    members: list[MemberHealthDto] = Field(default_factory=list)
    # для компонентів, що працюють не повністю: наслідки і порядок відновлення
    impact: str | None = None
    still_works: str | None = None
    recovery: str | None = None
    data_loss: str | None = None


class SystemHealthDto(BaseModel):
    status: str                          # ok / degraded / down
    summary: str
    checked_at: datetime
    elapsed_ms: float
    components: list[ComponentHealthDto] = Field(default_factory=list)
