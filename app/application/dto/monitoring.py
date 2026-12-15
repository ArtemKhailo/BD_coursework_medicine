"""DTO керування навантаженням і моніторингу."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class RateConfigDto(BaseModel):
    rate: int = Field(ge=10, le=5000, description="Цільова швидкість, док/с")


class LoadSettingsDto(BaseModel):
    """Зміна режиму з UI: будь-яке поле можна не передавати."""
    write_enabled: bool | None = None
    write_rate: int | None = Field(default=None, ge=10, le=5000, description="Запис, док/с")
    read_enabled: bool | None = None
    read_rate: int | None = Field(default=None, ge=1, le=1000, description="Читання, запитів/с")


class LoadStateDto(BaseModel):
    """Поточний стан генератора, черги і фонового читача."""
    write_enabled: bool = False
    write_rate: int = 100
    generated: int = 0                 # скільки документів створив генератор
    write_errors: int = 0              # пакети, які не вдалося записати
    queue_size: int = 0                # пакетів у черзі зараз
    queue_max: int = 0                 # місткість черги (обмежена)
    read_enabled: bool = False
    read_rate: int = 20
    reads_per_sec: float = 0.0         # виконано читань за останню секунду
    read_latency_avg_ms: float = 0.0   # за останні 5 с
    read_latency_p95_ms: float = 0.0
    read_repeat_ratio: float = 0.0     # частка повторних запитів (ціль <= 0,2)
    read_errors: int = 0
    read_total: int = 0
    source: str = ""                   # звідки генератор бере документи


class SearchLogDto(BaseModel):
    query_id: UUID
    raw_query: str
    status: str            # «Знайдено» / «Пусто»
    cache_hit: bool
    latency_ms: int
    created_at: datetime


class StatsDto(BaseModel):
    """Знімок статистики для UI (SSE, раз на секунду)."""
    current_rate: int                      # цільова швидкість запису з Redis
    total_ingested: int                    # збережено за весь час (сума ingest_log у MongoDB)
    stored: int = 0                        # документів у колекції генератора зараз (MongoDB)
    write_per_sec: float = 0.0             # фактична швидкість запису за даними БД
    total_searches: int = 0
    cache_hit_ratio: float = 0.0           # за останніми 200 запитами
    recent_queries: list[SearchLogDto] = Field(default_factory=list)
    load: LoadStateDto | None = None
    errors: list[str] = Field(default_factory=list)   # які джерела статистики недоступні
