"""Стан системи: опитує всі сховища паралельно і додає до збоїв наслідки та кроки відновлення."""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import asdict
from datetime import datetime, timezone

from app.application.dto.system import ComponentHealthDto, SystemHealthDto
from app.application.ports.inbound.get_system_health import GetSystemHealth
from app.domain.entities.system_health import DEGRADED, DOWN, OK, ComponentHealth
from app.domain.ports.outbound import HealthProbe
from app.domain.services.risk_catalog import scenario_for

logger = logging.getLogger(__name__)

# Без цих компонентів не працює основна частина системи
CRITICAL = {"mongos"}


def overall(components: list[ComponentHealth]) -> str:
    if any(c.status == DOWN and c.name in CRITICAL for c in components):
        return DOWN
    if any(c.status != OK for c in components):
        return DEGRADED
    return OK


def summary(components: list[ComponentHealth]) -> str:
    bad = [c for c in components if c.status != OK]
    if not bad:
        return "Усі компоненти працюють"
    names = ", ".join(f"{c.name} ({'недоступний' if c.status == DOWN else 'частково'})" for c in bad)
    return f"Проблеми: {names}"


class GetSystemHealthHandler(GetSystemHealth):
    def __init__(self, probes: list[HealthProbe]) -> None:
        self._probes = probes
        self._last: dict[str, str] = {}          # попередній стан, щоб писати в журнал лише зміни

    async def handle(self) -> SystemHealthDto:
        started = time.perf_counter()
        results = await asyncio.gather(*(p.check() for p in self._probes))
        components = [c for group in results for c in group]
        self._log_changes(components)

        dtos = []
        for c in components:
            dto = ComponentHealthDto(**{k: v for k, v in asdict(c).items() if k != "members"},
                                     members=[asdict(m) for m in c.members])
            scenario = scenario_for(c.name, c.kind)
            if c.status != OK and scenario is not None:
                dto.impact, dto.still_works = scenario.impact, scenario.still_works
                dto.recovery, dto.data_loss = scenario.recovery, scenario.data_loss
            dtos.append(dto)
        return SystemHealthDto(
            status=overall(components), summary=summary(components),
            checked_at=datetime.now(timezone.utc),
            elapsed_ms=round((time.perf_counter() - started) * 1000, 1),
            components=dtos,
        )

    def _log_changes(self, components: list[ComponentHealth]) -> None:
        """WARNING, коли компонент перестав працювати; INFO, коли відновився."""
        for c in components:
            before = self._last.get(c.name)
            if before is not None and before != c.status:
                if c.status == OK:
                    logger.info("Компонент %s відновився (%s -> ok)", c.name, before)
                else:
                    logger.warning("Компонент %s: %s -> %s. %s", c.name, before, c.status, c.detail)
            self._last[c.name] = c.status
