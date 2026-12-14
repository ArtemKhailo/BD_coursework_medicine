"""Етап 19: налаштування логування з конфігурації, буфер журналу, живий потік, HTTP-логування."""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

import pytest

from app.application.commands.set_log_level_handler import SetLogLevelHandler
from app.application.dto.logs import LogLevelDto, LogsQuery
from app.application.queries.search_logs_handler import SearchLogsHandler
from app.application.queries.stream_logs_handler import StreamLogsHandler
from app.infrastructure.observability.logging_config import (
    HANDLER_TAG, MemoryLogStore, request_id_var, setup_logging,
)
from app.infrastructure.observability.mongo_command_logger import MongoCommandLogger
from app.infrastructure.settings import LoggingSettings, load_settings


@pytest.fixture
def store(tmp_path):
    """setup_logging у тимчасовий файл; після тесту коренвий логер повертається як був."""
    root = logging.getLogger()
    level, handlers = root.level, list(root.handlers)
    settings = LoggingSettings(level="DEBUG", file=str(tmp_path / "app.log"), buffer_size=100)
    yield setup_logging(settings)
    for h in list(root.handlers):
        if getattr(h, HANDLER_TAG, False):
            root.removeHandler(h)
            h.close()
    root.handlers[:] = handlers
    root.setLevel(level)


# ---------------------------------------------------------------- налаштування
def test_setup_from_config(tmp_path, store):
    root = logging.getLogger()
    ours = [h for h in root.handlers if getattr(h, HANDLER_TAG, False)]
    assert len(ours) == 3                                   # консоль, буфер, файл
    assert root.level == logging.DEBUG
    assert logging.getLogger("pymongo").level == logging.WARNING
    logging.getLogger("app.test").info("рядок у файл")
    for h in ours:
        h.flush()
    assert "INFO    app.test [-] рядок у файл" in (tmp_path / "app.log").read_text(encoding="utf-8")


def test_setup_twice_does_not_duplicate_handlers(tmp_path, store):
    setup_logging(LoggingSettings(level="INFO", file=""))
    ours = [h for h in logging.getLogger().handlers if getattr(h, HANDLER_TAG, False)]
    assert len(ours) == 2                                   # без файлу: консоль і буфер
    assert logging.getLogger().level == logging.INFO


def test_bad_level_rejected():
    with pytest.raises(ValueError):
        setup_logging(LoggingSettings(level="VERBOSE"))


def test_config_loggers_are_merged(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text("logging:\n  level: debug\n  loggers:\n    app.http: error\n", encoding="utf-8")
    settings = load_settings(cfg)
    assert settings.logging.loggers["app.http"] == "ERROR"
    assert settings.logging.loggers["pymongo"] == "WARNING"     # типові значення лишаються


# ---------------------------------------------------------------- буфер і пошук
def test_search_by_level_text_logger_and_request(store):
    log = logging.getLogger("app.infrastructure.test")
    log.debug("деталі запиту")
    log.info("Пошук paracetamol -> 5 результатів")
    token = request_id_var.set("abc12345")
    logging.getLogger("app.http").warning("GET /api/search -> 503")
    request_id_var.reset(token)
    try:
        raise RuntimeError("база недоступна")
    except RuntimeError:
        log.exception("Збій")

    assert [r.level for r in store.search("WARNING")] == ["WARNING", "ERROR"]
    assert store.search(text="PARACETAMOL")[0].level == "INFO"
    assert [r.logger for r in store.search(logger="app.http")] == ["app.http"]
    assert store.search(text="abc12345")[0].request_id == "abc12345"
    assert "RuntimeError: база недоступна" in store.search("ERROR")[0].message
    assert len(store.search(limit=2)) == 2


def test_buffer_keeps_last_records(store):
    for i in range(150):
        logging.getLogger("app.test").info("рядок %d", i)
    records = store.search(limit=1000)
    assert store.size() == 100 and records[-1].message == "рядок 149"
    assert records[0].seq < records[-1].seq


def test_runtime_level_change(store):
    store.set_level("WARNING")
    logging.getLogger("app.test").info("не потрапить")
    assert not store.search(text="не потрапить")
    assert store.get_level() == "WARNING"
    with pytest.raises(ValueError):
        store.set_level("TRACE")


async def test_follow_gets_new_records_live(store):
    stream = store.follow("INFO")
    task = asyncio.ensure_future(stream.__anext__())
    await asyncio.sleep(0)                                   # підписка зареєстрована
    logging.getLogger("app.test").debug("відфільтрується")
    logging.getLogger("app.test").info("новий рядок")
    record = await asyncio.wait_for(task, 1)
    assert record.message == "новий рядок"
    await stream.aclose()


# ---------------------------------------------------------------- обробники
async def test_handlers(store):
    logging.getLogger("app.test").info("для пошуку")
    result = await SearchLogsHandler(store).handle(LogsQuery(min_level="INFO", text="для пошуку"))
    assert result.level == "DEBUG" and result.records[0].message == "для пошуку"

    changed = await SetLogLevelHandler(store).handle(LogLevelDto(level="ERROR"))
    assert changed.level == "ERROR"
    assert store.search(text="змінено")[0].level == "WARNING"   # зміна рівня сама потрапляє в журнал

    stream = StreamLogsHandler(store).stream("ERROR")
    task = asyncio.ensure_future(stream.__anext__())
    await asyncio.sleep(0)
    logging.getLogger("app.test").error("збій")
    assert (await asyncio.wait_for(task, 1)).message == "збій"
    await stream.aclose()


# ---------------------------------------------------------------- HTTP і MongoDB
def test_request_logging_middleware(store):
    pytest.importorskip("httpx")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.infrastructure.observability.request_logging import RequestLoggingMiddleware

    app = FastAPI()
    app.add_middleware(RequestLoggingMiddleware, slow_request_ms=1000)

    @app.get("/ok")
    async def ok():
        logging.getLogger("app.inner").info("всередині запиту")
        return {"ok": True}

    @app.get("/boom")
    async def boom():
        raise RuntimeError("щось зламалося")

    @app.get("/api/logs")
    async def quiet():
        return {}

    client = TestClient(app, raise_server_exceptions=False)
    response = client.get("/ok?q=1")
    rid = response.headers["X-Request-ID"]
    lines = store.search(text=rid)
    assert [r.logger for r in lines] == ["app.inner", "app.http"]
    assert lines[-1].message.startswith("GET /ok?q=1 -> 200")

    response = client.get("/boom")
    assert response.status_code == 500 and response.json()["request_id"]
    error = store.search("ERROR")[-1]
    assert "GET /boom -> 500" in error.message and "RuntimeError: щось зламалося" in error.message

    client.get("/api/logs")
    assert not store.search(text="GET /api/logs")


def test_mongo_command_logger(store):
    listener = MongoCommandLogger()
    started = SimpleNamespace(command_name="find", command={"find": "medicines"},
                              database_name="medicine", request_id=7)
    done = SimpleNamespace(command_name="find", request_id=7, duration_micros=3200,
                           connection_id=("127.0.0.1", 27017))
    listener.started(started)
    listener.succeeded(done)
    assert store.search(logger="app.db.mongo")[-1].message == \
        "find medicine.medicines -> 127.0.0.1:27017, 3.2 мс"

    store.set_level("INFO")                                  # на INFO команди не пишуться
    listener.started(started)
    listener.succeeded(done)
    assert len(store.search(logger="app.db.mongo")) == 1


def test_logs_routes_exist():
    from app.presentation.rest.logs_controller import LogsController
    paths = {(r.path, tuple(sorted(r.methods))) for r in LogsController(None, None, None).router.routes}
    assert ("/api/logs/stream", ("GET",)) in paths and ("/api/logs/level", ("PUT",)) in paths
