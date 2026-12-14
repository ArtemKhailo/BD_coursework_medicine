"""Динамічне балансування: поріг міграції і вивід стану (без запущеної БД)."""
import importlib.util
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "balancing.py"
spec = importlib.util.spec_from_file_location("balancing", SCRIPT)
bal = importlib.util.module_from_spec(spec)
sys.modules["balancing"] = bal          # потрібно для @dataclass у модулі, завантаженому з файлу
spec.loader.exec_module(bal)

MIB = bal.MIB


def shard(name, size_mib, docs=0, chunks=1, draining=False):
    return bal.ShardState(name, chunks, docs, int(size_mib * MIB), draining)


def test_threshold_is_three_chunks():
    assert bal.threshold_bytes(128) == 384 * MIB
    assert bal.threshold_bytes(2) == 6 * MIB


def test_default_chunk_size_never_balances_our_collection():
    # Фактичний розподіл medicines: 46,38 / 54,59 / 53,28 МіБ
    state = bal.ClusterState([shard("shard3rs", 46.38), shard("shard1rs", 54.59),
                              shard("shard2rs", 53.28)], chunk_size_mb=128)
    assert not bal.needs_balancing(state)


def test_small_chunk_size_triggers_balancing():
    state = bal.ClusterState([shard("shard3rs", 46.38), shard("shard1rs", 54.59),
                              shard("shard2rs", 53.28)], chunk_size_mb=2)
    assert bal.needs_balancing(state)


def test_new_empty_shard_triggers_balancing():
    state = bal.ClusterState([shard("shard1rs", 51), shard("shard2rs", 51),
                              shard("shard3rs", 52), shard("shard4rs", 0)], chunk_size_mb=2)
    assert bal.needs_balancing(state)


def test_mongodb_verdict_wins_over_own_estimate():
    # після першої міграції розрахунок може бути трохи вище порогу, але MongoDB вже вважає колекцію збалансованою
    state = bal.ClusterState([shard("shard1rs", 54.6), shard("shard2rs", 53.3), shard("shard3rs", 48.48)],
                             chunk_size_mb=2, compliant=True)
    assert not bal.needs_balancing(state)
    state.compliant = False
    assert bal.needs_balancing(state)


def test_draining_shard_with_data_needs_balancing_and_is_not_compared():
    shards = [shard("shard1rs", 50), shard("shard2rs", 50), shard("shard5rs", 10, docs=500, draining=True)]
    assert bal.imbalance(shards) == (0, 2)
    assert bal.needs_balancing(bal.ClusterState(shards, chunk_size_mb=2))


def test_format_state_shows_shares_and_threshold():
    state = bal.ClusterState([shard("shard1rs", 50, docs=75_000, chunks=10),
                              shard("shard2rs", 50, docs=25_000, chunks=4)],
                             chunk_size_mb=2, balancer_mode="full", compliant=True)
    text = bal.format_state(state)
    assert "75.0%" in text and "25.0%" in text
    assert "поріг міграції: 6 МБ" in text
    assert "100 000" in text
    assert "збалансовано" in text


def test_format_state_explains_orphans():
    s1 = shard("shard1rs", 50, docs=1000)
    s1.orphans = 2769
    text = bal.format_state(bal.ClusterState([s1, shard("shard3rs", 48, docs=1000)], chunk_size_mb=2))
    assert "2 769" in text and "15 хв" in text
