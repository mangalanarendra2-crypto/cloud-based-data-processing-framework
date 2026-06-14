"""
connectors/cloud.py — Async connectors for AWS S3, HTTP endpoints, and an
in-memory mock connector for testing.
"""

from __future__ import annotations

import asyncio
import io
import json
from typing import Any, AsyncIterator, Dict, List, Optional

import aiohttp

from cloud_data_framework.core.base import (
    DataFormat,
    DataRecord,
    SinkConnector,
    SourceConnector,
)
from cloud_data_framework.utils.helpers import async_retry, get_logger

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# In-memory mock (great for unit tests and local development)
# ---------------------------------------------------------------------------

class MemorySourceConnector(SourceConnector):
    """
    Returns a fixed list of records.  Useful for testing.

    Config keys:
        records (list of dicts)
        format  (str, default "json")
    """

    async def connect(self) -> None:
        self._connected = True

    async def disconnect(self) -> None:
        self._connected = False

    async def read(self) -> AsyncIterator[DataRecord]:
        raw_records: List[Any] = self.config.get("records", [])
        fmt = DataFormat(self.config.get("format", "json"))
        for item in raw_records:
            yield DataRecord(payload=item, format=fmt, source=self.name)
            await asyncio.sleep(0)  # yield control


class MemorySinkConnector(SinkConnector):
    """
    Accumulates written records in `self.written`.  Useful for testing.
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        super().__init__(name, config)
        self.written: List[DataRecord] = []

    async def connect(self) -> None:
        self._connected = True

    async def disconnect(self) -> None:
        self._connected = False

    async def write(self, record: DataRecord) -> None:
        self.written.append(record)


# ---------------------------------------------------------------------------
# HTTP / Webhook source
# ---------------------------------------------------------------------------

class HttpSourceConnector(SourceConnector):
    """
    Polls a JSON HTTP endpoint and yields records.

    Config keys:
        url          (str)              — endpoint URL
        method       (str, "GET")       — HTTP method
        headers      (dict, {})         — extra HTTP headers
        payload      (dict, {})         — request body for POST/PUT
        results_path (str, "")          — dot-path to the list inside the response
        poll_interval (float, 0)        — if > 0, keep polling; else single fetch
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        super().__init__(name, config)
        self._session: Optional[aiohttp.ClientSession] = None

    async def connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers=self.config.get("headers", {}),
        )
        self._connected = True
        logger.info("HttpSourceConnector '%s' connected to %s", self.name, self.config.get("url"))

    async def disconnect(self) -> None:
        if self._session:
            await self._session.close()
        self._connected = False

    @async_retry(max_attempts=3, delay=1.0)
    async def _fetch(self) -> Any:
        url = self.config["url"]
        method = self.config.get("method", "GET").upper()
        body = self.config.get("payload", None)

        async with self._session.request(method, url, json=body) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def read(self) -> AsyncIterator[DataRecord]:
        interval = float(self.config.get("poll_interval", 0))
        results_path: str = self.config.get("results_path", "")

        while True:
            raw = await self._fetch()
            items = self._extract(raw, results_path)
            if not isinstance(items, list):
                items = [items]
            for item in items:
                yield DataRecord(payload=item, format=DataFormat.JSON, source=self.name)
            if interval <= 0:
                break
            await asyncio.sleep(interval)

    @staticmethod
    def _extract(data: Any, path: str) -> Any:
        if not path:
            return data
        for part in path.split("."):
            data = data[part]
        return data


class HttpSinkConnector(SinkConnector):
    """
    POSTs each record as JSON to a webhook URL.

    Config keys:
        url     (str)   — target URL
        headers (dict)  — extra HTTP headers
        batch   (bool)  — if True, use write_batch to POST arrays
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        super().__init__(name, config)
        self._session: Optional[aiohttp.ClientSession] = None

    async def connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers=self.config.get("headers", {"Content-Type": "application/json"}),
        )
        self._connected = True

    async def disconnect(self) -> None:
        if self._session:
            await self._session.close()
        self._connected = False

    @async_retry(max_attempts=3, delay=0.5)
    async def write(self, record: DataRecord) -> None:
        url = self.config["url"]
        async with self._session.post(url, json=record.payload) as resp:
            resp.raise_for_status()

    @async_retry(max_attempts=3, delay=0.5)
    async def write_batch(self, records: List[DataRecord]) -> None:
        url = self.config["url"]
        payload = [r.payload for r in records]
        async with self._session.post(url, json=payload) as resp:
            resp.raise_for_status()


# ---------------------------------------------------------------------------
# S3 connector (uses boto3 under the hood — async wrapper)
# ---------------------------------------------------------------------------

class S3SourceConnector(SourceConnector):
    """
    Streams newline-delimited JSON objects from one or more S3 objects.

    Config keys:
        bucket      (str)               — S3 bucket name
        prefix      (str, "")           — key prefix to list
        key         (str, optional)     — single object key (skips listing)
        region      (str, "us-east-1")
        access_key  (str, optional)     — falls back to env / IAM role
        secret_key  (str, optional)
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        super().__init__(name, config)
        self._s3: Any = None

    async def connect(self) -> None:
        # Lazy import so boto3 is optional at install time for non-AWS users
        try:
            import boto3  # type: ignore
        except ImportError as exc:
            raise RuntimeError("Install boto3 to use S3SourceConnector") from exc

        session = boto3.Session(
            aws_access_key_id=self.config.get("access_key"),
            aws_secret_access_key=self.config.get("secret_key"),
            region_name=self.config.get("region", "us-east-1"),
        )
        self._s3 = session.client("s3")
        self._connected = True
        logger.info("S3SourceConnector '%s' connected to bucket '%s'",
                    self.name, self.config["bucket"])

    async def disconnect(self) -> None:
        self._s3 = None
        self._connected = False

    async def read(self) -> AsyncIterator[DataRecord]:
        bucket = self.config["bucket"]
        keys: List[str] = []

        if "key" in self.config:
            keys = [self.config["key"]]
        else:
            prefix = self.config.get("prefix", "")
            resp = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: self._s3.list_objects_v2(Bucket=bucket, Prefix=prefix),
            )
            keys = [obj["Key"] for obj in resp.get("Contents", [])]

        for key in keys:
            logger.info("Reading s3://%s/%s", bucket, key)
            response = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda k=key: self._s3.get_object(Bucket=bucket, Key=k),
            )
            body = response["Body"].read().decode("utf-8")
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    payload = line  # treat as raw string
                yield DataRecord(
                    payload=payload,
                    format=DataFormat.JSON,
                    source=f"s3://{bucket}/{key}",
                )


class S3SinkConnector(SinkConnector):
    """
    Writes records as newline-delimited JSON to a single S3 object.

    Config keys:
        bucket      (str)
        key         (str)               — destination object key
        region      (str, "us-east-1")
        access_key  (str, optional)
        secret_key  (str, optional)
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        super().__init__(name, config)
        self._s3: Any = None
        self._buffer: List[str] = []

    async def connect(self) -> None:
        try:
            import boto3  # type: ignore
        except ImportError as exc:
            raise RuntimeError("Install boto3 to use S3SinkConnector") from exc

        session = boto3.Session(
            aws_access_key_id=self.config.get("access_key"),
            aws_secret_access_key=self.config.get("secret_key"),
            region_name=self.config.get("region", "us-east-1"),
        )
        self._s3 = session.client("s3")
        self._connected = True

    async def disconnect(self) -> None:
        await self._flush()
        self._s3 = None
        self._connected = False

    async def write(self, record: DataRecord) -> None:
        self._buffer.append(json.dumps(record.payload))

    async def _flush(self) -> None:
        if not self._buffer or not self._s3:
            return
        body = "\n".join(self._buffer)
        bucket = self.config["bucket"]
        key = self.config["key"]
        await asyncio.get_event_loop().run_in_executor(
            None,
            lambda: self._s3.put_object(
                Bucket=bucket, Key=key,
                Body=body.encode("utf-8"),
                ContentType="application/x-ndjson",
            ),
        )
        logger.info("Flushed %d records to s3://%s/%s", len(self._buffer), bucket, key)
        self._buffer.clear()


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

SOURCE_REGISTRY: Dict[str, type] = {
    "memory": MemorySourceConnector,
    "http":   HttpSourceConnector,
    "s3":     S3SourceConnector,
}

SINK_REGISTRY: Dict[str, type] = {
    "memory": MemorySinkConnector,
    "http":   HttpSinkConnector,
    "s3":     S3SinkConnector,
}


def build_source(type_: str, name: str, params: Dict[str, Any]) -> SourceConnector:
    cls = SOURCE_REGISTRY.get(type_)
    if cls is None:
        raise ValueError(f"Unknown source type '{type_}'. Available: {list(SOURCE_REGISTRY)}")
    return cls(name=name, config=params)


def build_sink(type_: str, name: str, params: Dict[str, Any]) -> SinkConnector:
    cls = SINK_REGISTRY.get(type_)
    if cls is None:
        raise ValueError(f"Unknown sink type '{type_}'. Available: {list(SINK_REGISTRY)}")
    return cls(name=name, config=params)
