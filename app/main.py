"""Точка входу FastAPI для каталогу препаратів.

Об'єкти збирає Container (композиційний корінь): він створює адаптери БД
і підставляє їх в обробники. main.py лише вмикає контролери в застосунок.
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from app.infrastructure.config.container import Container
from app.infrastructure.observability.db_errors import (
    database_error_handler, database_errors, graph_error_handler, graph_errors,
)
from app.infrastructure.observability.request_logging import RequestLoggingMiddleware
from app.infrastructure.settings import load_settings
from app.presentation.rest.analogues_controller import AnaloguesController
from app.presentation.rest.analytics_controller import AnalyticsController
from app.presentation.rest.logs_controller import LogsController
from app.presentation.rest.system_controller import SystemController
from app.presentation.rest.medicine_controller import MedicineController
from app.presentation.rest.rate_controller import RateController
from app.presentation.rest.search_controller import SearchController
from app.presentation.stream.stats_stream_controller import StatsStreamController
from workers.load_runner import build_load_runner

WEB_DIR = Path(__file__).resolve().parent / "presentation" / "web"


def create_app(config_path: str = "config.yaml") -> FastAPI:
    settings = load_settings(config_path)
    container = Container(settings)
    load_runner = build_load_runner(container)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            await container.start()
            yield
        finally:
            try:
                await load_runner.close()
            finally:
                await container.close()

    app = FastAPI(
        title="Medicine Catalog API",
        description="API for medicine catalog, filtering and full-text search",
        version="1.3.0",
        lifespan=lifespan,
    )

    # Етап 19: рядок журналу на кожен HTTP-запит, request_id, ERROR для необроблених винятків
    app.add_middleware(RequestLoggingMiddleware, slow_request_ms=settings.logging.slow_request_ms)

    # Етап 21: недоступна MongoDB або шарда - відповідь 503 з поясненням, а не 500
    for error_type in database_errors():
        app.add_exception_handler(error_type, database_error_handler)
    for error_type in graph_errors():
        app.add_exception_handler(error_type, graph_error_handler)

    # Каталог препаратів
    controller = MedicineController(
        list_medicines=container.list_medicines_handler(),
        get_card=container.get_medicine_card_handler(),
        create_medicine=container.create_medicine_handler(),
        update_medicine=container.update_medicine_handler(),
        delete_medicine=container.delete_medicine_handler(),
        get_facets=container.get_medicine_facets_handler(),
    )

    app.include_router(controller.router)

    # Аналоги препарату: обхід графа Neo4j (МАЄ_АНАЛОГ, без указаних побічних ефектів)
    app.include_router(AnaloguesController(get_analogues=container.get_analogues_handler()).router)

    # Етап 14: статистика з усіх шард (map-reduce)
    analytics = AnalyticsController(
        get_shard_stats=container.get_shard_stats_handler(),
        get_sales_stats=container.get_sales_stats_handler(),   # статистика продажів за датами
    )
    app.include_router(analytics.router)

    # Етап 15: повнотекстовий пошук із кешуванням
    search = SearchController(search_medicines=container.search_medicines_handler())
    app.include_router(search.router)

    # Етап 19: журнал застосунку - пошук, живий потік, зміна рівня
    logs = LogsController(
        search_logs=container.search_logs_handler(),
        stream_logs=container.stream_logs_handler(),
        set_log_level=container.set_log_level_handler(),
    )
    app.include_router(logs.router)

    # Етап 21: стан усіх компонентів для вкладки «Стан системи»
    app.include_router(SystemController(get_system_health=container.system_health).router)

    # Навантаження: генератор запису, фонове читання, статистика в реальному часі
    control_load = container.control_load_handler(load_runner)
    app.include_router(RateController(configure_rate=container.configure_rate_handler(),
                                      control_load=control_load).router)
    app.include_router(StatsStreamController(get_stats=container.get_stats_handler(control_load)).router)

    # Головна сторінка каталогу
    @app.get("/", include_in_schema=False)
    async def home():
        return FileResponse(WEB_DIR / "index.html")

    # Перевірка роботи сервера і того, яка реалізація DocumentRepository працює (етап 17)
    @app.get("/health", tags=["system"])
    async def health():
        return {
            "status": "running",
            "mongo_repository": settings.mongo.repository,             # driver або odm
            "document_adapter": type(container.documents).__name__,    # клас, що реально працює
        }

    return app
