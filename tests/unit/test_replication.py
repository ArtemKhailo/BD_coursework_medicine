"""Реплікація: налаштування читання і запису з config.yaml."""
import pytest
import yaml
from pathlib import Path
from pymongo import ReadPreference

from app.infrastructure.persistence.mongo_options import read_preference, write_concern_value
from app.infrastructure.settings import load_settings

ROOT = Path(__file__).resolve().parents[2]


def test_options_from_config():
    mongo = load_settings(ROOT / "config.yaml").mongo
    assert read_preference(mongo.read_preference) == ReadPreference.PRIMARY
    assert read_preference(mongo.analytics_read_preference) == ReadPreference.SECONDARY_PREFERRED
    assert write_concern_value(mongo.write_concern) == "majority" and write_concern_value("1") == 1
    with pytest.raises(ValueError):
        read_preference("secondaryprefered")


def test_every_replica_set_has_three_members():
    files = ["docker-compose.mongo.yml", "docker-compose.mongo.replica.yml", "docker-compose.mongo.replica-all.yml"]
    members = {}
    for name in files:
        services = yaml.safe_load((ROOT / "docker" / name).read_text(encoding="utf-8"))["services"]
        for service in services.values():
            command = service.get("command", [])
            if "--replSet" in command:
                rs = command[command.index("--replSet") + 1]
                members[rs] = members.get(rs, 0) + 1
    assert {k: members[k] for k in ("shard1rs", "shard2rs", "shard3rs", "cfgrs")} == {
        "shard1rs": 3, "shard2rs": 3, "shard3rs": 3, "cfgrs": 3}
