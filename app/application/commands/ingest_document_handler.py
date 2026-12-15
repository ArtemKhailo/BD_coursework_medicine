"""Шлях команд: валідація -> ключ розподілу -> пакетний запис у сховища -> метрика.

Сховища, які не передано (None), пропускаються: генератор навантаження пише лише
в MongoDB, щоб не змінювати пошуковий індекс і граф основного каталогу.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import replace

from app.application.dto.ingest import IngestBatchDto, IngestResultDto
from app.application.mappers import ingest_dto_to_medicine, ingest_dto_to_search_document
from app.application.ports.inbound.ingest_document import IngestDocument
from app.domain.ports.outbound import DocumentRepository, GraphRepository, MetricsSink, SearchIndex
from app.domain.services.document_validator import DocumentValidator
from app.domain.services.shard_key_service import ShardKeyService

logger = logging.getLogger(__name__)


class IngestDocumentHandler(IngestDocument):
    def __init__(self, documents: DocumentRepository, search_index: SearchIndex | None,
                 graph: GraphRepository | None, metrics: MetricsSink,
                 validator: DocumentValidator, shard_keys: ShardKeyService) -> None:
        self._documents = documents
        self._search_index = search_index
        self._graph = graph
        self._metrics = metrics
        self._validator = validator
        self._shard_keys = shard_keys

    async def handle(self, batch: IngestBatchDto) -> IngestResultDto:
        """Записує пакет у всі передані сховища паралельно (asyncio.gather). Якщо хоч одне
        впало, кидає виняток, щоб споживач черги повторив пакет."""
        valid, valid_dtos, errors = [], [], []
        for dto in batch.documents:
            medicine = ingest_dto_to_medicine(dto)
            problems = self._validator.validate(medicine)
            if problems:
                errors.append(f"{dto.name}: {'; '.join(problems)}")
                continue
            key = self._shard_keys.compute(medicine)
            valid.append(replace(medicine, therapeutic_class=key.therapeutic_class))
            valid_dtos.append(dto)

        started = time.perf_counter()
        writes = [self._documents.create_many(valid)]
        if self._search_index is not None:
            writes.append(self._search_index.index_many(
                [ingest_dto_to_search_document(d) for d in valid_dtos]))
        if self._graph is not None:
            writes.append(self._graph.upsert_many(valid))
        results = await asyncio.gather(*writes) if valid else [0]
        inserted = int(results[0])
        duration_ms = int((time.perf_counter() - started) * 1000)

        if inserted:
            await self._metrics.record_ingest(inserted, duration_ms)
        if errors:
            logger.warning("Пакет: %d документів відхилено валідацією", len(errors))
        return IngestResultDto(accepted=inserted, rejected=len(errors), errors=errors[:5])
