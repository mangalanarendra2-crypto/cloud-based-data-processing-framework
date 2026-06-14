"""
core/base.py — Abstract base classes for the framework.
All connectors, processors, and pipeline nodes inherit from these.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, AsyncIterator, Dict, List, Optional
from uuid import uuid4


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

class DataFormat(str, Enum):
    JSON = "json"
    CSV = "csv"
    PARQUET = "parquet"
    AVRO = "avro"
    RAW = "raw"


@dataclass
class DataRecord:
    """A single record flowing through the pipeline."""

    payload: Any
    format: DataFormat = DataFormat.JSON
    source: str = ""
    timestamp: datetime = field(default_factory=datetime.utcnow)
    record_id: str = field(default_factory=lambda: str(uuid4()))
    metadata: Dict[str, Any] = field(default_factory=dict)
    errors: List[str] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return len(self.errors) == 0

    def with_error(self, message: str) -> "DataRecord":
        """Return a copy of this record with an appended error."""
        copy = DataRecord(
            payload=self.payload,
            format=self.format,
            source=self.source,
            timestamp=self.timestamp,
            record_id=self.record_id,
            metadata=dict(self.metadata),
            errors=list(self.errors) + [message],
        )
        return copy

    def with_metadata(self, key: str, value: Any) -> "DataRecord":
        """Return a copy of this record with extra metadata."""
        meta = dict(self.metadata)
        meta[key] = value
        return DataRecord(
            payload=self.payload,
            format=self.format,
            source=self.source,
            timestamp=self.timestamp,
            record_id=self.record_id,
            metadata=meta,
            errors=list(self.errors),
        )


# ---------------------------------------------------------------------------
# Connector base
# ---------------------------------------------------------------------------

class BaseConnector(ABC):
    """Abstract base for all data source/sink connectors."""

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        self.name = name
        self.config = config
        self._connected = False

    @abstractmethod
    async def connect(self) -> None:
        """Open the connection to the external resource."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Cleanly close the connection."""

    async def __aenter__(self) -> "BaseConnector":
        await self.connect()
        return self

    async def __aexit__(self, *_) -> None:
        await self.disconnect()


class SourceConnector(BaseConnector):
    """Reads records from an external system."""

    @abstractmethod
    async def read(self) -> AsyncIterator[DataRecord]:
        """Yield records one at a time."""
        ...  # pragma: no cover


class SinkConnector(BaseConnector):
    """Writes records to an external system."""

    @abstractmethod
    async def write(self, record: DataRecord) -> None:
        """Persist a single record."""

    async def write_batch(self, records: List[DataRecord]) -> None:
        """Default implementation — override for bulk writes."""
        await asyncio.gather(*(self.write(r) for r in records))


# ---------------------------------------------------------------------------
# Processor base
# ---------------------------------------------------------------------------

class BaseProcessor(ABC):
    """
    A stateless transformation step.
    Receives one record, returns zero or more records.
    """

    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None) -> None:
        self.name = name
        self.config = config or {}

    @abstractmethod
    async def process(self, record: DataRecord) -> List[DataRecord]:
        """Transform, filter, or split the record."""

    async def process_batch(self, records: List[DataRecord]) -> List[DataRecord]:
        """Default batch implementation — override for vectorised ops."""
        results: List[DataRecord] = []
        for record in records:
            results.extend(await self.process(record))
        return results
