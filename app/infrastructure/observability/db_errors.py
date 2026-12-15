"""Помилки MongoDB, що означають «база тимчасово недоступна» (етап 21).

Такі помилки перетворюються на відповідь 503 з поясненням замість 500 з трасуванням:
користувач бачить, що частина системи недоступна, а в журнал іде запис ERROR.
"""
from __future__ import annotations

import logging

from fastapi import Request
from fastapi.responses import JSONResponse
from pymongo.errors import BulkWriteError, ConnectionFailure, OperationFailure, PyMongoError

from app.infrastructure.observability.logging_config import request_id_var

logger = logging.getLogger("app.http")

# Коди MongoDB: вузол або шарда недоступні, вибори primary, вичерпано час
UNAVAILABLE_CODES = {6, 7, 50, 89, 91, 133, 189, 202, 262, 9001, 10107, 11600, 11602, 13435, 13436}


def is_unavailable(exc: BaseException) -> bool:
    if isinstance(exc, ConnectionFailure) or getattr(exc, "timeout", False):
        return True
    if isinstance(exc, BulkWriteError):
        codes = {e.get("code") for e in exc.details.get("writeErrors", [])}
        return bool(codes & UNAVAILABLE_CODES)
    if isinstance(exc, OperationFailure):
        return exc.code in UNAVAILABLE_CODES
    return type(exc).__name__ == "CollectionWasNotInitialized"     # Beanie ще не підключено


async def database_error_handler(request: Request, exc: Exception) -> JSONResponse:
    request_id = request_id_var.get()
    if is_unavailable(exc):
        logger.error("%s %s: MongoDB або одна з шард недоступна - %s", request.method, request.url.path,
                     str(exc).split(",")[0][:200])
        return JSONResponse(status_code=503, content={
            "detail": "База даних тимчасово недоступна (MongoDB або одна з шард). "
                      "Стан компонентів - на вкладці «Стан системи».",
            "request_id": request_id,
        })
    logger.error("%s %s: помилка MongoDB", request.method, request.url.path, exc_info=exc)
    return JSONResponse(status_code=500, content={"detail": "Помилка бази даних", "request_id": request_id})


async def graph_error_handler(request: Request, exc: Exception) -> JSONResponse:
    """Neo4j недоступна або вимагає іншого пароля: 503 замість 500, решта системи працює."""
    logger.error("%s %s: Neo4j недоступна - %s", request.method, request.url.path, str(exc).split("\n")[0][:200])
    return JSONResponse(status_code=503, content={
        "detail": "Графова база Neo4j недоступна, аналоги тимчасово не показуються. "
                  "Стан компонентів - на вкладці «Стан системи».",
        "request_id": request_id_var.get(),
    })


def graph_errors() -> tuple[type[BaseException], ...]:
    try:
        from neo4j.exceptions import DriverError, Neo4jError
    except ImportError:
        return ()
    return (DriverError, Neo4jError)


def database_errors() -> tuple[type[BaseException], ...]:
    """Типи винятків для app.add_exception_handler."""
    types: list[type[BaseException]] = [PyMongoError]
    try:
        from beanie.exceptions import CollectionWasNotInitialized
        types.append(CollectionWasNotInitialized)
    except ImportError:
        pass
    return tuple(types)
