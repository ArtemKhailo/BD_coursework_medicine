"""Application залежить лише від Domain; кожен обробник реалізує свій вхідний порт."""
import ast
from pathlib import Path

from app.application import commands, queries
from app.application.ports import inbound

APP = Path(__file__).resolve().parents[2] / "app" / "application"
FORBIDDEN = ("app.infrastructure", "app.presentation", "workers")


def test_application_has_no_infrastructure_imports():
    for file in APP.rglob("*.py"):
        tree = ast.parse(file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(FORBIDDEN), f"{file}: {node.module}"


def test_every_handler_implements_an_inbound_port():
    ports = tuple(getattr(inbound, n) for n in inbound.__all__)
    for pkg in (commands, queries):
        for name in pkg.__all__:
            obj = getattr(pkg, name)
            if name.endswith("Handler"):
                assert issubclass(obj, ports), name


def test_configure_rate_writes_redis_key():
    import asyncio
    from app.application.constants import RATE_KEY
    from app.application.dto import RateConfigDto

    class Cache:
        def __init__(self):
            self.data = {}

        async def set(self, key, value, ttl_seconds=None):
            self.data[key] = value

    cache = Cache()
    result = asyncio.run(commands.ConfigureRateHandler(cache=cache).handle(RateConfigDto(rate=500)))
    assert result.rate == 500 and cache.data[RATE_KEY] == "500"
