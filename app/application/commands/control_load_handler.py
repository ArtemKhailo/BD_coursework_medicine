"""Керування навантаженням з UI: швидкість запису -> Redis (config:rate), решта -> LoadDriver."""
from __future__ import annotations

from dataclasses import asdict

from app.application.dto.monitoring import LoadSettingsDto, LoadStateDto, RateConfigDto
from app.application.ports.inbound.configure_rate import ConfigureRate
from app.application.ports.inbound.control_load import ControlLoad
from app.domain.ports.outbound import LoadDriver


class ControlLoadHandler(ControlLoad):
    def __init__(self, driver: LoadDriver, configure_rate: ConfigureRate) -> None:
        self._driver = driver
        self._configure_rate = configure_rate

    def state(self) -> LoadStateDto:
        return LoadStateDto(**asdict(self._driver.status()))

    async def apply(self, settings: LoadSettingsDto) -> LoadStateDto:
        rate = settings.write_rate
        if rate is None and settings.write_enabled:
            rate = self._driver.status().write_rate   # при старті ключ у Redis має бути
        if rate is not None:
            await self._configure_rate.handle(RateConfigDto(rate=rate))
        await self._driver.configure(settings.write_enabled, settings.write_rate,
                                     settings.read_enabled, settings.read_rate)
        return self.state()

    async def reset(self) -> LoadStateDto:
        await self._driver.reset()
        return self.state()
