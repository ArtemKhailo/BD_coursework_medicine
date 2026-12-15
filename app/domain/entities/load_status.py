"""Значення «Стан навантаження»: генератор, черга і фоновий читач у поточний момент."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class LoadStatus:
    write_enabled: bool = False
    write_rate: int = 100
    generated: int = 0
    write_errors: int = 0
    queue_size: int = 0
    queue_max: int = 0
    read_enabled: bool = False
    read_rate: int = 20
    reads_per_sec: float = 0.0
    read_latency_avg_ms: float = 0.0
    read_latency_p95_ms: float = 0.0
    read_repeat_ratio: float = 0.0
    read_errors: int = 0
    read_total: int = 0
    source: str = ""
