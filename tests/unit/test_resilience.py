"""Етап 21: стан системи, наслідки збоїв, неповний map-reduce, 503 замість 500."""
from __future__ import annotations

import logging

import pytest

from app.application.dto.analytics import ShardStatsQuery
from app.application.dto.sales import SalesStatsQuery
from app.application.queries.get_sales_stats_handler import GetSalesStatsHandler
from app.application.queries.get_shard_stats_handler import GetShardStatsHandler
from app.application.queries.get_system_health_handler import GetSystemHealthHandler, overall
from app.domain.entities.sales_stats import SalesPartial, SalesShardPartial
from app.domain.entities.shard_stats import GroupPartial, ShardPartial, ShardPartition
from app.domain.entities.system_health import DEGRADED, DOWN, OK, ComponentHealth, MemberHealth
from app.domain.ports.outbound import HealthProbe, SalesAnalytics, ShardAnalytics
from app.domain.services.risk_catalog import SCENARIOS, scenario_for
from app.infrastructure.observability.health_probes import members_from_monitor, status_from_members


# ---------------------------------------------------------------- каталог ризиків
def test_every_component_has_recovery_plan():
    for name in ("mongos", "cfgrs", "shard", "elasticsearch", "redis"):
        s = SCENARIOS[name]
        assert s.impact and s.still_works and s.recovery and s.data_loss
    assert scenario_for("shard3rs", "shard") is SCENARIOS["shard"]
    assert scenario_for("unknown", "other") is None


# ---------------------------------------------------------------- монітор replica set
def test_replica_set_status_from_mongos_monitor():
    monitor = {"hosts": [
        {"addr": "shard1:27018", "ok": False, "ismaster": False, "pingTimeMillis": None},
        {"addr": "shard1b:27018", "ok": True, "ismaster": True, "pingTimeMillis": 1},
        {"addr": "shard1c:27018", "ok": True, "secondary": True, "pingTimeMillis": 2},
    ]}
    members = members_from_monitor(monitor)
    assert [m.role for m in members] == ["unknown", "primary", "secondary"]
    assert status_from_members(members) == DEGRADED          # новий primary обрано, один вузол лежить
    assert status_from_members(members[:1]) == DOWN           # немає primary
    assert status_from_members(members[1:]) == OK


# ---------------------------------------------------------------- обробник стану
class FakeProbe(HealthProbe):
    def __init__(self, components):
        self.components = components

    async def check(self):
        return self.components


async def test_health_adds_impact_and_recovery_only_for_problems():
    probe = FakeProbe([
        ComponentHealth("mongos", "router", OK, 1.0),
        ComponentHealth("shard2rs", "shard", DOWN, None, "дані недоступні",
                        (MemberHealth("shard2:27018", "unknown", False),)),
        ComponentHealth("redis", "cache", OK, 0.3),
    ])
    result = await GetSystemHealthHandler([probe]).handle()
    assert result.status == DEGRADED
    shard = next(c for c in result.components if c.name == "shard2rs")
    assert shard.recovery and "docker start" in shard.recovery and shard.members[0].ok is False
    assert next(c for c in result.components if c.name == "redis").recovery is None
    assert "shard2rs" in result.summary


def test_mongos_down_means_system_down():
    assert overall([ComponentHealth("mongos", "router", DOWN)]) == DOWN
    assert overall([ComponentHealth("redis", "cache", DOWN)]) == DEGRADED
    assert overall([ComponentHealth("redis", "cache", OK)]) == OK


async def test_health_logs_only_state_changes(caplog):
    probe = FakeProbe([ComponentHealth("redis", "cache", OK)])
    handler = GetSystemHealthHandler([probe])
    with caplog.at_level(logging.INFO):
        await handler.handle()
        probe.components = [ComponentHealth("redis", "cache", DOWN, detail="не відповідає")]
        await handler.handle()
        await handler.handle()
        probe.components = [ComponentHealth("redis", "cache", OK)]
        await handler.handle()
    messages = [r.getMessage() for r in caplog.records if "redis" in r.getMessage()]
    assert len(messages) == 2 and "ok -> down" in messages[0] and "відновився" in messages[1]


# ---------------------------------------------------------------- неповний map-reduce
class HalfDownShards(ShardAnalytics):
    async def partitions(self):
        return [ShardPartition("shard1rs"), ShardPartition("shard2rs")]

    async def map_partition(self, partition, group_by, filters):
        if partition.shard == "shard2rs":
            raise RuntimeError("FailedToSatisfyReadPreference: shard2rs")
        return ShardPartial("shard1rs", [GroupPartial("cardiac", 2, 20.0, 5.0, 15.0, 1, 2)], 3.0)

    async def aggregate(self, group_by, filters):
        raise AssertionError("вбудована агрегація не повинна виконуватись без усіх шард")


async def test_catalog_stats_survive_one_shard_down():
    result = await GetShardStatsHandler(HalfDownShards()).handle(ShardStatsQuery())
    assert result.complete is False and result.unavailable_shards == ["shard2rs"]
    assert result.total_documents == 2 and result.native is None and result.matches_native is None


class AllDown(HalfDownShards):
    async def map_partition(self, partition, group_by, filters):
        raise RuntimeError("усі шарди недоступні")


async def test_all_shards_down_raises():
    with pytest.raises(RuntimeError):
        await GetShardStatsHandler(AllDown()).handle(ShardStatsQuery())


class SalesHalfDown(SalesAnalytics):
    async def partitions(self):
        return [ShardPartition("shard1rs"), ShardPartition("shard2rs")]

    async def map_partition(self, partition, group_by, date_from, date_to):
        if partition.shard == "shard2rs":
            raise RuntimeError("shard2rs недоступна")
        return SalesShardPartial("shard1rs", [SalesPartial("2026-12-01", 1, 2, 100.0, 50.0, 50.0, "cardiac")], 2.0)

    async def aggregate(self, group_by, date_from, date_to):
        raise AssertionError


async def test_sales_stats_survive_one_shard_down():
    result = await GetSalesStatsHandler(SalesHalfDown()).handle(SalesStatsQuery())
    assert result.complete is False and result.unavailable_shards == ["shard2rs"]
    assert result.total_orders == 1 and result.native is None


# ---------------------------------------------------------------- 503 замість 500
def test_database_unavailable_errors_are_recognised():
    pymongo_errors = pytest.importorskip("pymongo.errors")
    from app.infrastructure.observability.db_errors import is_unavailable

    assert is_unavailable(pymongo_errors.ServerSelectionTimeoutError("no servers"))
    assert is_unavailable(pymongo_errors.OperationFailure("shard down", code=133))
    assert is_unavailable(pymongo_errors.BulkWriteError({"writeErrors": [{"index": 0, "code": 133}]}))
    assert not is_unavailable(pymongo_errors.OperationFailure("bad query", code=2))
    assert not is_unavailable(pymongo_errors.BulkWriteError({"writeErrors": [{"index": 0, "code": 11000}]}))


def test_unavailable_database_returns_503(monkeypatch):
    pytest.importorskip("httpx")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from pymongo.errors import ServerSelectionTimeoutError

    from app.infrastructure.observability.db_errors import database_error_handler, database_errors

    app = FastAPI()
    for error_type in database_errors():
        app.add_exception_handler(error_type, database_error_handler)

    @app.get("/boom")
    async def boom():
        raise ServerSelectionTimeoutError("mongos:27017 refused")

    response = TestClient(app).get("/boom")
    assert response.status_code == 503 and "недоступна" in response.json()["detail"]


def test_routes_exist():
    from app.presentation.rest.system_controller import SystemController
    assert "/api/system/health" in {r.path for r in SystemController(None).router.routes}


def test_mongo_timeout_setting(tmp_path):
    from app.infrastructure.settings import load_settings
    cfg = tmp_path / "config.yaml"
    cfg.write_text("mongo:\n  timeout_ms: 5000\n", encoding="utf-8")
    assert load_settings(cfg).mongo.timeout_ms == 5000


def test_outage_script_keeps_failed_documents_for_retry():
    import importlib.util
    import sys
    from pathlib import Path
    errors = pytest.importorskip("pymongo.errors")
    path = Path(__file__).resolve().parents[2] / "scripts" / "shard_outage_test.py"
    spec = importlib.util.spec_from_file_location("shard_outage_test", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["shard_outage_test"] = module
    spec.loader.exec_module(module)

    batch = module.make_batch(0, 4)
    exc = errors.BulkWriteError({"writeErrors": [{"index": 1, "code": 133}, {"index": 2, "code": 11000}]})
    assert module.failed_documents(batch, exc) == [batch[1]]        # дублікат уже записаний раніше
    timeout = errors.NetworkTimeout("timed out")
    assert module.failed_documents(batch, timeout) == batch          # невідомо, що записано - повторити все
    concern = errors.BulkWriteError({"writeErrors": [], "writeConcernErrors": [{"code": 64}]})
    assert module.failed_documents(batch, concern) == batch
