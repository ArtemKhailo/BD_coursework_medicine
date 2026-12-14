"""HTTP-логування (етап 19): кожен запит - один рядок INFO з методом, URL, статусом і часом.

* 4xx - INFO, 5xx і повільні запити - WARNING, необроблений виняток - ERROR з трасуванням;
* кожен запит отримує request_id (заголовок X-Request-ID у відповіді), який потрапляє в усі
  рядки журналу цього запиту, тож у вкладці «Логи» їх можна зібрати пошуком за id.
"""
from __future__ import annotations

import logging
import time
import uuid

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.infrastructure.observability.logging_config import request_id_var

logger = logging.getLogger("app.http")

# Ці адреси не логуються: живий потік і опитування журналу засмітили б сам журнал.
QUIET_PREFIXES = ("/api/logs", "/api/system", "/favicon.ico")   # опитуються кожні кілька секунд


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, slow_request_ms: int = 1000) -> None:
        super().__init__(app)
        self._slow_ms = slow_request_ms

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex[:8]
        token = request_id_var.set(request_id)
        started = time.perf_counter()
        url = request.url.path + (f"?{request.url.query}" if request.url.query else "")
        quiet = request.url.path.startswith(QUIET_PREFIXES)
        try:
            response = await call_next(request)
        except Exception:
            elapsed = (time.perf_counter() - started) * 1000
            logger.error("%s %s -> 500 (%.1f мс): необроблений виняток",
                         request.method, url, elapsed, exc_info=True)
            response = JSONResponse({"detail": "Внутрішня помилка сервера", "request_id": request_id},
                                    status_code=500)
        else:
            elapsed = (time.perf_counter() - started) * 1000
            if not quiet:
                if response.status_code >= 500:
                    level = logging.WARNING
                elif elapsed >= self._slow_ms:
                    level = logging.WARNING
                else:
                    level = logging.INFO
                slow = " - повільний запит" if elapsed >= self._slow_ms else ""
                logger.log(level, "%s %s -> %d (%.1f мс)%s",
                           request.method, url, response.status_code, elapsed, slow)
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-ID"] = request_id
        return response
