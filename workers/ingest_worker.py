"""Записувач: бере пакети з черги і передає їх у шлях команд (IngestDocument).

У застосунку працює кілька записувачів паралельно (load.writers у config.yaml), тому
пакети пишуться в MongoDB одночасно, а mongos розносить їх по шардах.
"""
from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from pydantic import ValidationError

from app.application.dto.ingest import IngestBatchDto, IngestDocumentDto
from app.application.ports.inbound.ingest_document import IngestDocument

logger = logging.getLogger(__name__)


class BatchSource(Protocol):
    """Джерело пакетів (MemoryQueueAdapter / QueueAdapter задовольняють протокол структурно)."""

    async def consume(self, callback: Callable[[list[dict[str, Any]]], Awaitable[None]]) -> None: ...


class IngestWorker:
    def __init__(self, ingest: IngestDocument, source: BatchSource) -> None:
        self._ingest = ingest
        self._source = source
        self.written = 0
        self.rejected = 0

    async def on_batch(self, documents: list[dict[str, Any]]) -> None:
        """dict -> IngestDocumentDto -> IngestDocument.handle(). Помилка запису прокидається
        далі, щоб черга повторила пакет; некоректні документи лише рахуються."""
        dtos = []
        for doc in documents:
            try:
                dtos.append(IngestDocumentDto.model_validate(doc))
            except ValidationError:
                self.rejected += 1
        if not dtos:
            return
        result = await self._ingest.handle(IngestBatchDto(documents=dtos))
        self.written += result.accepted
        self.rejected += result.rejected

    async def run(self) -> None:
        await self._source.consume(self.on_batch)
