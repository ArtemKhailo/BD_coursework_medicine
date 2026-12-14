"""DTO журналу застосунку: GET /api/logs, GET /api/logs/stream, PUT /api/logs/level."""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

Level = Literal["DEBUG", "INFO", "WARNING", "ERROR"]


class LogRecordDto(BaseModel):
    seq: int
    time: datetime
    level: str
    logger: str
    message: str
    request_id: str | None = None


class LogsQuery(BaseModel):
    min_level: Level = "DEBUG"          # показати цей рівень і важливіші
    text: str | None = None              # пошук у тексті, назві логера або request_id
    logger: str | None = None            # префікс назви логера, наприклад app.infrastructure
    limit: int = Field(200, ge=1, le=2000)


class LogsResult(BaseModel):
    level: str                           # поточний рівень логування застосунку
    buffered: int                        # скільки записів зберігається в пам'яті
    records: list[LogRecordDto] = Field(default_factory=list)


class LogLevelDto(BaseModel):
    level: Level
