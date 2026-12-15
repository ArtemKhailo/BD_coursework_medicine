"""REST: керування навантаженням з UI (слайдери запису і читання, кнопки).

PUT /api/rate {"rate": 500}       - лише швидкість запису (ключ config:rate у Redis)
GET /api/load                     - стан генератора, черги і читача
PUT /api/load {...}               - увімкнути/вимкнути запис і читання, змінити швидкості
POST /api/load/reset              - зупинити запис і очистити колекцію генератора
"""
from __future__ import annotations

from fastapi import APIRouter

from app.application.dto.monitoring import LoadSettingsDto, LoadStateDto, RateConfigDto
from app.application.ports.inbound.configure_rate import ConfigureRate
from app.application.ports.inbound.control_load import ControlLoad


class RateController:
    def __init__(self, configure_rate: ConfigureRate, control_load: ControlLoad) -> None:
        self._configure_rate = configure_rate
        self._load = control_load
        self.router = APIRouter(prefix="/api", tags=["load"])
        self.router.add_api_route("/rate", self.set_rate, methods=["PUT"], response_model=RateConfigDto)
        self.router.add_api_route("/load", self.get_load, methods=["GET"], response_model=LoadStateDto)
        self.router.add_api_route("/load", self.set_load, methods=["PUT"], response_model=LoadStateDto)
        self.router.add_api_route("/load/reset", self.reset, methods=["POST"], response_model=LoadStateDto)

    async def set_rate(self, config: RateConfigDto) -> RateConfigDto:
        return await self._configure_rate.handle(config)

    async def get_load(self) -> LoadStateDto:
        return self._load.state()

    async def set_load(self, settings: LoadSettingsDto) -> LoadStateDto:
        return await self._load.apply(settings)

    async def reset(self) -> LoadStateDto:
        return await self._load.reset()
