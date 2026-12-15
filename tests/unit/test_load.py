"""Навантаження: генератор -> обмежена черга -> записувачі, фоновий читач, статистика."""
import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

from app.application.commands import ControlLoadHandler, ConfigureRateHandler, IngestDocumentHandler
from app.application.constants import RATE_KEY
from app.application.dto import LoadSettingsDto, MedicineCard, MedicineListResult, SearchResult
from app.application.queries import GetStatsHandler
from app.domain.entities.search_log_entry import SearchLogEntry
from app.domain.ports.outbound import LoadTarget
from app.domain.services.document_validator import DocumentValidator
from app.domain.services.shard_key_service import ShardKeyService
from app.infrastructure.messaging import MemoryQueueAdapter
from workers.generator import LoadGenerator
from workers.ingest_worker import IngestWorker
from workers.load_runner import LoadRunner
from workers.reader import ShadowReader


class Cache:
    def __init__(self, data=None):
        self.data = dict(data or {})

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ttl_seconds=None):
        self.data[key] = value

    async def delete(self, key):
        self.data.pop(key, None)


class Repo:
    def __init__(self):
        self.docs = []

    async def create_many(self, medicines):
        self.docs.extend(medicines)
        return len(medicines)


class Metrics:
    def __init__(self):
        self.batches = []
        self.queries = []

    async def record_ingest(self, batch_size, duration_ms):
        self.batches.append(batch_size)

    async def total_ingested(self):
        return sum(self.batches)

    async def recent_queries(self, limit=20):
        return self.queries[:limit]

    async def count_queries(self):
        return len(self.queries)


class Target(LoadTarget):
    def __init__(self, repo):
        self.repo = repo
        self.prepared = 0

    async def prepare(self):
        self.prepared += 1

    async def count(self):
        return len(self.repo.docs)

    async def reset(self):
        self.repo.docs.clear()


def _line(name="aspirin 75 tablet", price=120.0):
    return json.dumps({"medicine_id": str(uuid4()), "source_id": 1, "name": name,
                       "therapeutic_class": "cardiac", "is_habit_forming": False,
                       "is_prescription": False, "manufacturer": "Lab", "price": price})


def test_rate_batch_and_delay():
    gen = LoadGenerator(publisher=None, cache=Cache(), batch_size=500)
    assert gen.batch_for(10) == 1 and gen.batch_for(1000) == 100 and gen.batch_for(5000) == 500
    assert LoadGenerator.compute_delay(1000, 100) == 0.1


def test_rate_comes_from_redis_and_is_clamped():
    gen = LoadGenerator(publisher=None, cache=Cache({RATE_KEY: "99999"}))
    assert asyncio.run(gen.read_rate()) == 5000


def test_file_is_repeated_with_new_ids(tmp_path):
    (tmp_path / "medicines.jsonl").write_text(_line() + "\n" + _line("b") + "\n", encoding="utf-8")
    gen = LoadGenerator(publisher=None, cache=Cache(), prepared_dir=tmp_path)
    batch = next(gen.iter_batches(5))
    assert len(batch) == 5 and len({d["medicine_id"] for d in batch}) == 5 and gen.copy == 3


def test_synthetic_documents_without_file(tmp_path):
    gen = LoadGenerator(publisher=None, cache=Cache(), prepared_dir=tmp_path)
    assert "синтетичні" in gen.source and len(next(gen.iter_batches(3))) == 3


def test_queue_is_bounded():
    async def scenario():
        queue = MemoryQueueAdapter(maxsize=2)
        await queue.publish_batch([{}])
        await queue.publish_batch([{}])
        blocked = asyncio.create_task(queue.publish_batch([{}]))
        await asyncio.sleep(0.05)
        assert not blocked.done() and queue.size == 2      # генератор чекає: зворотний тиск
        assert queue.clear() == 2
        await asyncio.wait_for(blocked, 1)
    asyncio.run(scenario())


def test_pipeline_writes_everything(tmp_path):
    """Генератор -> черга -> 2 записувачі -> репозиторій: нічого не губиться."""
    (tmp_path / "medicines.jsonl").write_text("\n".join(_line(f"m{i}") for i in range(50)), encoding="utf-8")

    async def scenario():
        repo, metrics = Repo(), Metrics()
        queue = MemoryQueueAdapter(maxsize=5)
        cache = Cache({RATE_KEY: "1000"})
        gen = LoadGenerator(queue, cache, tmp_path, batch_size=50)
        ingest = IngestDocumentHandler(repo, None, None, metrics, DocumentValidator(), ShardKeyService())
        writers = [IngestWorker(ingest, queue) for _ in range(2)]
        reader = ShadowReader(None, None, None, prepared_dir=tmp_path)
        runner = LoadRunner(gen, writers, queue, reader, Target(repo))
        control = ControlLoadHandler(runner, ConfigureRateHandler(cache))
        state = await control.apply(LoadSettingsDto(write_enabled=True, write_rate=1000))
        assert state.write_enabled and cache.data[RATE_KEY] == "1000"
        await asyncio.sleep(0.35)
        await control.apply(LoadSettingsDto(write_enabled=False))
        await asyncio.sleep(0.1)                 # записувачі дописують чергу
        generated = runner.status().generated
        await runner.close()
        return generated, len(repo.docs), sum(metrics.batches)
    generated, stored, logged = asyncio.run(scenario())
    assert generated >= 200 and stored == generated == logged


def test_invalid_documents_are_rejected():
    async def scenario():
        repo, metrics = Repo(), Metrics()
        ingest = IngestDocumentHandler(repo, None, None, metrics, DocumentValidator(), ShardKeyService())
        worker = IngestWorker(ingest, None)
        await worker.on_batch([json.loads(_line()), json.loads(_line(price=5000)), {"name": "x"}])
        return worker, repo
    worker, repo = asyncio.run(scenario())
    assert worker.written == 1 and worker.rejected == 2 and len(repo.docs) == 1


class _Card:
    async def handle(self, medicine_id):
        return None


class _Search:
    async def handle(self, query):
        return SearchResult(items=[], total=0)


class _List:
    async def handle(self, query):
        card = MedicineCard(medicine_id=uuid4(), name="x", therapeutic_class="cardiac",
                            is_habit_forming=False, is_prescription=False, manufacturer="m", price=100)
        return MedicineListResult(items=[card], total=1)


def test_reader_keeps_repeats_under_20_percent(tmp_path):
    async def scenario():
        reader = ShadowReader(_Card(), _Search(), _List(), prepared_dir=tmp_path, rate=500, seed=1)
        task = asyncio.create_task(reader.run())
        await asyncio.sleep(0.6)
        reader.stop()
        await asyncio.gather(task, return_exceptions=True)
        return reader
    reader = asyncio.run(scenario())
    assert reader.total > 100 and reader.errors == 0
    assert reader.repeats / reader.total <= 0.21


def test_stats_from_database():
    async def scenario():
        repo, metrics = Repo(), Metrics()
        metrics.batches = [100]
        metrics.queries = [SearchLogEntry(uuid4(), "fever", "fever", 3, True, 5, __import__("datetime").datetime.now()),
                           SearchLogEntry(uuid4(), "xqzvk", "xqzvk", 0, False, 9, __import__("datetime").datetime.now())]
        handler = GetStatsHandler(metrics, Cache({RATE_KEY: "250"}), Target(repo))
        first = await handler.handle()
        handler._last_sample = (handler._last_sample[0] - 1.0, 100)
        metrics.batches.append(500)
        second = await handler.handle()
        return first, second
    first, second = asyncio.run(scenario())
    assert first.current_rate == 250 and first.total_ingested == 100
    assert [q.status for q in first.recent_queries] == ["Знайдено", "Пусто"] and first.cache_hit_ratio == 0.5
    assert 400 <= second.write_per_sec <= 500


def test_stats_survive_unavailable_storage():
    class Broken(Metrics):
        async def total_ingested(self):
            raise ConnectionError("mongos down")
    stats = asyncio.run(GetStatsHandler(Broken(), Cache()).handle())
    assert stats.total_ingested == 0 and any("total" in e for e in stats.errors)
