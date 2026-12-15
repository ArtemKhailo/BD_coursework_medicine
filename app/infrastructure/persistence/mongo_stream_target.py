"""Адаптер MongoDB для LoadTarget: колекція medicines_stream для генератора навантаження.

Ключ шардінгу - хешований _id з попереднім розбиттям: кожен документ отримує випадковий
UUID, тож записи одразу рівномірно розходяться по ВСІХ шардах (на відміну від діапазонного
ключа каталогу, де новий клас спершу потрапляє в один діапазон).
"""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from pymongo.errors import OperationFailure

from app.domain.ports.outbound.load_target import LoadTarget

if TYPE_CHECKING:
    from pymongo import AsyncMongoClient

logger = logging.getLogger(__name__)

STREAM_COLLECTION = "medicines_stream"
CHUNKS_PER_SHARD = 2
ALREADY_SHARDED = 20   # AlreadyInitialized (старіші версії) - колекцію вже шардовано


class MongoStreamTarget(LoadTarget):
    def __init__(self, client: AsyncMongoClient, database: str = "medicine",
                 collection: str = STREAM_COLLECTION) -> None:
        self._client = client
        self._database = database
        self._collection_name = collection
        self._collection = client[database][collection]
        self._prepared = False

    @property
    def collection_name(self) -> str:
        return self._collection_name

    async def prepare(self) -> None:
        if self._prepared:
            return
        admin = self._client.admin
        namespace = f"{self._database}.{self._collection_name}"
        shards = await self._client["config"]["shards"].count_documents({})
        try:
            await admin.command("enableSharding", self._database)
        except OperationFailure:
            pass   # база вже шардована
        try:
            await admin.command("shardCollection", namespace, key={"_id": "hashed"},
                                numInitialChunks=max(1, shards) * CHUNKS_PER_SHARD)
            logger.info("MongoDB: %s шардовано за хешованим _id, %d шард", namespace, shards)
        except OperationFailure as exc:
            if exc.code != ALREADY_SHARDED and "already" not in str(exc).lower():
                raise
        self._prepared = True

    async def count(self) -> int:
        """Оцінка кількості з метаданих (без перебору документів): дешево робити щосекунди."""
        return int(await self._collection.estimated_document_count())

    async def reset(self) -> None:
        await self._collection.drop()
        self._prepared = False
        await self.prepare()
        logger.info("MongoDB: колекцію %s очищено", self._collection_name)
