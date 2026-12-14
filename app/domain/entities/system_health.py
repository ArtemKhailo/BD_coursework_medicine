"""Стан компонентів системи (етап 21): що працює, що ні, і що це означає для користувача."""
from __future__ import annotations

from dataclasses import dataclass, field

OK, DEGRADED, DOWN = "ok", "degraded", "down"
STATUSES = (OK, DEGRADED, DOWN)


@dataclass(frozen=True)
class MemberHealth:
    """Вузол replica set (видно через монітор mongos)."""
    host: str
    role: str            # primary / secondary / unknown
    ok: bool
    ping_ms: float | None = None


@dataclass(frozen=True)
class ComponentHealth:
    name: str                       # mongos, cfgrs, shard1rs, elasticsearch, redis
    kind: str                       # router / config / shard / search / cache
    status: str                     # ok / degraded / down
    latency_ms: float | None = None
    detail: str = ""
    members: tuple[MemberHealth, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class RiskScenario:
    """Що відбувається, коли компонент недоступний, і як швидко відновити систему."""
    component: str
    impact: str              # що втрачає користувач
    still_works: str         # що продовжує працювати
    recovery: str            # дії для відновлення
    data_loss: str           # чи можна втратити дані
