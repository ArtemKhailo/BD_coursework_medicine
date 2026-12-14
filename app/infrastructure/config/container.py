"""Композиційний корінь: єдине місце, що знає і порти, і їхні реалізації.

Створює клієнти БД, адаптери та підставляє їх у обробники (інверсія залежностей).
Решта коду працює лише з інтерфейсами.
"""

from __future__ import annotations

import asyncio
import logging

from pymongo import AsyncMongoClient
from elasticsearch import AsyncElasticsearch
from redis.asyncio import Redis

from app.application.commands import (
    ConfigureRateHandler,
    CreateMedicineHandler,
    DeleteMedicineHandler,
    IngestDocumentHandler,
    SetLogLevelHandler,
    UpdateMedicineHandler,
)

from app.application.queries import (
    GetAnaloguesHandler,
    GetMedicineCardHandler,
    GetMedicineFacetsHandler,
    GetSalesStatsHandler,
    GetShardStatsHandler,
    GetStatsHandler,
    GetSystemHealthHandler,
    ListMedicinesHandler,
    SearchLogsHandler,
    SearchMedicinesHandler,
    StreamLogsHandler,
)

from app.domain.ports.outbound import DocumentRepository
from app.domain.services.query_normalizer import QueryNormalizer
from app.domain.services.sales_reducer import SalesReducer
from app.domain.services.stats_reducer import StatsReducer
from app.infrastructure.settings import Settings
from app.infrastructure.messaging import QueueAdapter
from app.infrastructure.observability import (
    ElasticHealthProbe, MongoCommandLogger, MongoHealthProbe, MongoMetricsAdapter, RedisHealthProbe, setup_logging,
)

from app.infrastructure.persistence import (
    MongoDocumentAdapter,
    MongoSalesAnalyticsAdapter,
    MongoShardAnalyticsAdapter,
    Neo4jGraphAdapter,
    RedisCacheAdapter,
    SearchIndexAdapter,
)

logger = logging.getLogger(__name__)


class Container:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

        # Логування (етап 19): консоль, файл і буфер для вкладки «Логи»
        self.log_store = setup_logging(settings.logging)

        # MongoDB; слухач пише кожну команду в журнал на рівні DEBUG
        # timeoutMS (етап 21): жодна операція не чекає довше за mongo.timeout_ms,
        # тож при недоступній шарді сторінка отримує 503, а не «висить».
        self._mongo_client = AsyncMongoClient(settings.mongo.uri, serverSelectionTimeoutMS=3000,
                                              timeoutMS=settings.mongo.timeout_ms,
                                              event_listeners=[MongoCommandLogger()])

        self.documents: DocumentRepository = self._document_repository(settings)

        # Аналітика по шардах
        self.shard_analytics: MongoShardAnalyticsAdapter = (MongoShardAnalyticsAdapter(self._mongo_client,settings.mongo.database,))

        # Статистика продажів (колекція sales, map-reduce за датами)
        self.sales_analytics = MongoSalesAnalyticsAdapter(self._mongo_client, settings.mongo.database)

        # Elasticsearch
        # одна повторна спроба і 10 с замість 3 спроб по 30 с: недоступний пошук видно одразу
        self._elastic_client = AsyncElasticsearch(settings.elastic.url, request_timeout=10, max_retries=1)

        self.search_index = SearchIndexAdapter(self._elastic_client, settings.elastic.index)

        # Redis
        self._redis_client = Redis.from_url(settings.redis.url, decode_responses=True, socket_connect_timeout=2, socket_timeout=2)

        self.cache = RedisCacheAdapter(self._redis_client)

        # Метрики пошукових запитів
        self.metrics = MongoMetricsAdapter(self._mongo_client, settings.mongo.database)

        # Стан системи (етап 21): один обробник, щоб він пам'ятав попередній стан компонентів
        self.system_health = GetSystemHealthHandler([
            MongoHealthProbe(self._mongo_client, settings.mongo.database),
            ElasticHealthProbe(self._elastic_client),
            RedisHealthProbe(self._redis_client),
        ])
        self._init_task: asyncio.Task | None = None

        # Компоненти, які ще не реалізовано
        self.graph: Neo4jGraphAdapter | None = None
        self.queue: QueueAdapter | None = None

    def _document_repository(self, settings: Settings) -> DocumentRepository:
        """Реалізація порту DocumentRepository: PyMongo-драйвер або ODM Beanie (етап 17)."""
        kind = settings.mongo.repository.strip().lower()
        if kind == "driver":
            return MongoDocumentAdapter(self._mongo_client, settings.mongo.database)
        if kind == "odm":
            # Імпорт тут, а не на початку модуля: beanie потрібен лише для цього режиму.
            from app.infrastructure.persistence.odm import BeanieDocumentAdapter
            return BeanieDocumentAdapter(self._mongo_client, settings.mongo.database)
        raise ValueError(f"mongo.repository: очікується driver або odm, отримано {kind!r}")

    # --- журнал застосунку (етап 19) ---
    def search_logs_handler(self) -> SearchLogsHandler:
        return SearchLogsHandler(self.log_store)

    def stream_logs_handler(self) -> StreamLogsHandler:
        return StreamLogsHandler(self.log_store)

    def set_log_level_handler(self) -> SetLogLevelHandler:
        return SetLogLevelHandler(self.log_store)

    async def start(self) -> None:
        """Підготовка застосунку до роботи.

        MongoDB та Elasticsearch наповнюються окремими
        скриптами завантаження даних.

        Клієнти відкривають з'єднання під час звернення. ODM-модель Beanie
        прив'язується до бази тут, бо для цього потрібне з'єднання з MongoDB.
        """
        init = getattr(self.documents, "init", None)
        if init is not None:
            try:
                await init()
            except Exception as exc:  # noqa: BLE001 - MongoDB ще не запущена
                # Етап 21: застосунок стартує і без MongoDB; ODM підключиться, щойно вона з'явиться.
                logger.error("ODM не підключено, MongoDB недоступна (%s). Повтор кожні 5 с",
                             str(exc).split(",")[0])
                self._init_task = asyncio.create_task(self._retry_init(init))
        logger.info("Застосунок запущено: DocumentRepository = %s, рівень логування %s, файл %s",
                    type(self.documents).__name__, self.log_store.get_level(),
                    self.settings.logging.file or "-")

    @staticmethod
    async def _retry_init(init) -> None:
        while True:
            await asyncio.sleep(5)
            try:
                await init()
            except Exception:  # noqa: BLE001
                continue
            logger.info("ODM підключено: MongoDB знову доступна")
            return

    async def close(self) -> None:
        """Закриває всі з'єднання зі сховищами."""
        if self._init_task is not None:
            self._init_task.cancel()

        try:
            await self._elastic_client.close()
        finally:
            try:
                await self._redis_client.aclose()
            finally:
                await self._mongo_client.close()

    # Фабрики обробників (шлях запитів)

    def search_medicines_handler(self) -> SearchMedicinesHandler:
        return SearchMedicinesHandler(
            search_index=self.search_index,
            cache=self.cache,
            documents=self.documents,
            metrics=self.metrics,
            normalizer=QueryNormalizer(),
            cache_ttl_seconds=self.settings.redis.search_ttl_seconds
        )

    def get_medicine_card_handler(self) -> GetMedicineCardHandler:
        return GetMedicineCardHandler(self.documents, cache=self.cache)

    def get_medicine_facets_handler(self) -> GetMedicineFacetsHandler:
        return GetMedicineFacetsHandler(self.documents)

    def get_analogues_handler(self) -> GetAnaloguesHandler:
        raise NotImplementedError

    def list_medicines_handler(self) -> ListMedicinesHandler:
        return ListMedicinesHandler(self.documents)

    def get_shard_stats_handler(self) -> GetShardStatsHandler:
        return GetShardStatsHandler(self.shard_analytics, StatsReducer())

    def get_sales_stats_handler(self) -> GetSalesStatsHandler:
        return GetSalesStatsHandler(self.sales_analytics, SalesReducer())

    def get_stats_handler(self) -> GetStatsHandler:
        raise NotImplementedError

    # Фабрики обробників (шлях команд)

    def ingest_document_handler(self) -> IngestDocumentHandler:
        raise NotImplementedError

    def configure_rate_handler(self) -> ConfigureRateHandler:
        raise NotImplementedError

    def create_medicine_handler(self) -> CreateMedicineHandler:
        raise NotImplementedError

    def update_medicine_handler(self) -> UpdateMedicineHandler:
        raise NotImplementedError

    def delete_medicine_handler(self) -> DeleteMedicineHandler:
        raise NotImplementedError