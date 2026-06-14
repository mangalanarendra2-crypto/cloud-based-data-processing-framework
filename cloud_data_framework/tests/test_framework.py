"""
tests/test_framework.py — Unit tests for core components.

Run with:   pytest tests/test_framework.py -v
"""

from __future__ import annotations

import asyncio
from typing import List

import pytest
import pytest_asyncio

from cloud_data_framework.core.base import DataFormat, DataRecord
from cloud_data_framework.core.context import PipelineRun, RunStatus
from cloud_data_framework.connectors.cloud import MemorySourceConnector, MemorySinkConnector
from cloud_data_framework.processors.builtin import (
    AggregateProcessor,
    FilterProcessor,
    TransformProcessor,
    ValidateProcessor,
    build_processor,
)
from cloud_data_framework.config.loader import ConfigLoader, PipelineConfig
from cloud_data_framework.pipeline.runner import execute_pipeline
from cloud_data_framework.utils.helpers import MetricsRegistry


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_record(payload: dict, **kwargs) -> DataRecord:
    return DataRecord(payload=payload, **kwargs)


async def collect_records(connector, records) -> List[DataRecord]:
    async with connector:
        result = []
        async for rec in connector.read():
            result.append(rec)
    return result


# ---------------------------------------------------------------------------
# DataRecord tests
# ---------------------------------------------------------------------------

class TestDataRecord:
    def test_valid_by_default(self):
        r = make_record({"a": 1})
        assert r.is_valid

    def test_with_error(self):
        r = make_record({"a": 1}).with_error("oops")
        assert not r.is_valid
        assert "oops" in r.errors

    def test_with_metadata(self):
        r = make_record({"a": 1}).with_metadata("source_env", "prod")
        assert r.metadata["source_env"] == "prod"

    def test_immutable_errors(self):
        r1 = make_record({"a": 1})
        r2 = r1.with_error("err1")
        r3 = r2.with_error("err2")
        assert len(r1.errors) == 0
        assert len(r2.errors) == 1
        assert len(r3.errors) == 2


# ---------------------------------------------------------------------------
# MemorySourceConnector tests
# ---------------------------------------------------------------------------

class TestMemoryConnector:
    @pytest.mark.asyncio
    async def test_yields_records(self):
        connector = MemorySourceConnector(
            name="test",
            config={"records": [{"x": 1}, {"x": 2}]},
        )
        records = await collect_records(connector, [])
        assert len(records) == 2
        assert records[0].payload == {"x": 1}

    @pytest.mark.asyncio
    async def test_empty_source(self):
        connector = MemorySourceConnector(name="empty", config={"records": []})
        records = await collect_records(connector, [])
        assert records == []

    @pytest.mark.asyncio
    async def test_sink_accumulates(self):
        sink = MemorySinkConnector(name="sink", config={})
        async with sink:
            await sink.write(make_record({"v": 10}))
            await sink.write(make_record({"v": 20}))
        assert len(sink.written) == 2
        assert sink.written[1].payload == {"v": 20}


# ---------------------------------------------------------------------------
# FilterProcessor tests
# ---------------------------------------------------------------------------

class TestFilterProcessor:
    @pytest.mark.asyncio
    async def test_eq_pass(self):
        p = FilterProcessor("f", {"field": "status", "operator": "eq", "value": "active"})
        r = make_record({"status": "active"})
        assert await p.process(r) == [r]

    @pytest.mark.asyncio
    async def test_eq_drop(self):
        p = FilterProcessor("f", {"field": "status", "operator": "eq", "value": "active"})
        r = make_record({"status": "inactive"})
        assert await p.process(r) == []

    @pytest.mark.asyncio
    async def test_gt(self):
        p = FilterProcessor("f", {"field": "age", "operator": "gt", "value": 18})
        assert await p.process(make_record({"age": 25})) != []
        assert await p.process(make_record({"age": 10})) == []

    @pytest.mark.asyncio
    async def test_regex(self):
        p = FilterProcessor("f", {"field": "email", "operator": "regex", "value": r"@acme\.com$"})
        assert await p.process(make_record({"email": "alice@acme.com"})) != []
        assert await p.process(make_record({"email": "bob@other.com"})) == []

    @pytest.mark.asyncio
    async def test_nested_field(self):
        p = FilterProcessor("f", {"field": "user.role", "operator": "eq", "value": "admin"})
        r = make_record({"user": {"role": "admin"}})
        assert await p.process(r) != []

    @pytest.mark.asyncio
    async def test_missing_field_drops(self):
        p = FilterProcessor("f", {"field": "missing", "operator": "eq", "value": "x"})
        r = make_record({})
        assert await p.process(r) == []

    def test_invalid_operator_raises(self):
        with pytest.raises(ValueError):
            FilterProcessor("f", {"field": "x", "operator": "INVALID", "value": 1})


# ---------------------------------------------------------------------------
# TransformProcessor tests
# ---------------------------------------------------------------------------

class TestTransformProcessor:
    @pytest.mark.asyncio
    async def test_renames_field(self):
        p = TransformProcessor("t", {
            "mappings": [{"source": "firstName", "target": "first_name"}]
        })
        result = await p.process(make_record({"firstName": "Alice", "age": 30}))
        assert result[0].payload["first_name"] == "Alice"
        assert "firstName" in result[0].payload  # not dropped

    @pytest.mark.asyncio
    async def test_drop_unmapped(self):
        p = TransformProcessor("t", {
            "mappings": [{"source": "id", "target": "event_id"}],
            "drop_unmapped": True,
        })
        result = await p.process(make_record({"id": 7, "noise": "ignore me"}))
        assert list(result[0].payload.keys()) == ["event_id"]

    @pytest.mark.asyncio
    async def test_cast_to_int(self):
        p = TransformProcessor("t", {
            "mappings": [{"source": "count", "target": "count", "cast": "int"}]
        })
        result = await p.process(make_record({"count": "42"}))
        assert result[0].payload["count"] == 42

    @pytest.mark.asyncio
    async def test_nested_target(self):
        p = TransformProcessor("t", {
            "mappings": [{"source": "name", "target": "user.full_name"}]
        })
        result = await p.process(make_record({"name": "Bob"}))
        assert result[0].payload["user"]["full_name"] == "Bob"


# ---------------------------------------------------------------------------
# ValidateProcessor tests
# ---------------------------------------------------------------------------

class TestValidateProcessor:
    @pytest.mark.asyncio
    async def test_valid_passes(self):
        p = ValidateProcessor("v", {
            "schema": {"id": {"type": "int", "required": True}, "name": {"type": "str"}}
        })
        result = await p.process(make_record({"id": 1, "name": "Alice"}))
        assert len(result) == 1
        assert result[0].is_valid

    @pytest.mark.asyncio
    async def test_missing_required_marks(self):
        p = ValidateProcessor("v", {"schema": {"id": {"required": True}}})
        result = await p.process(make_record({}))
        assert not result[0].is_valid

    @pytest.mark.asyncio
    async def test_wrong_type_marks(self):
        p = ValidateProcessor("v", {"schema": {"age": {"type": "int"}}})
        result = await p.process(make_record({"age": "not-a-number"}))
        assert not result[0].is_valid

    @pytest.mark.asyncio
    async def test_on_error_drop(self):
        p = ValidateProcessor("v", {
            "schema": {"required_field": {"required": True}},
            "on_error": "drop",
        })
        result = await p.process(make_record({}))
        assert result == []


# ---------------------------------------------------------------------------
# AggregateProcessor tests
# ---------------------------------------------------------------------------

class TestAggregateProcessor:
    @pytest.mark.asyncio
    async def test_count_flush(self):
        p = AggregateProcessor("agg", {
            "group_by": "category",
            "agg_field": "amount",
            "agg_func": "count",
            "flush_every": 3,
        })
        records = [make_record({"category": "A", "amount": 10}) for _ in range(3)]
        results = []
        for r in records:
            results.extend(await p.process(r))
        assert len(results) == 1
        assert results[0].payload["count_amount"] == 3

    @pytest.mark.asyncio
    async def test_sum(self):
        p = AggregateProcessor("agg", {
            "group_by": "type",
            "agg_field": "value",
            "agg_func": "sum",
            "flush_every": 2,
        })
        r1 = make_record({"type": "x", "value": 10})
        r2 = make_record({"type": "x", "value": 20})
        await p.process(r1)
        results = await p.process(r2)
        assert results[0].payload["sum_value"] == 30


# ---------------------------------------------------------------------------
# Config loader tests
# ---------------------------------------------------------------------------

class TestConfigLoader:
    def test_load_inline(self, tmp_path):
        yaml_content = """
name: test-pipeline
source:
  name: src
  type: memory
  params:
    records: []
sink:
  name: snk
  type: memory
  params: {}
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(yaml_content)
        loader = ConfigLoader(config_dir=tmp_path)
        config = loader.load("test.yaml")
        assert config.name == "test-pipeline"
        assert config.source.type == "memory"

    def test_invalid_batch_size(self):
        with pytest.raises(Exception):
            PipelineConfig(
                name="bad",
                source={"name": "s", "type": "memory", "params": {}},
                sink={"name": "k", "type": "memory", "params": {}},
                batch_size=-1,
            )


# ---------------------------------------------------------------------------
# End-to-end pipeline test
# ---------------------------------------------------------------------------

class TestPipelineE2E:
    @pytest.mark.asyncio
    async def test_filter_and_transform(self):
        config = PipelineConfig(
            name="e2e-test",
            source={
                "name": "src",
                "type": "memory",
                "params": {
                    "records": [
                        {"id": 1, "score": 90, "status": "pass"},
                        {"id": 2, "score": 40, "status": "fail"},
                        {"id": 3, "score": 75, "status": "pass"},
                    ]
                },
            },
            sink={"name": "snk", "type": "memory", "params": {}},
            processors=[
                {
                    "name": "drop-fails",
                    "type": "filter",
                    "params": {"field": "status", "operator": "eq", "value": "pass"},
                },
                {
                    "name": "rename-id",
                    "type": "transform",
                    "params": {
                        "mappings": [{"source": "id", "target": "record_id", "cast": "str"}]
                    },
                },
            ],
            batch_size=10,
        )

        run = await execute_pipeline(config)
        assert run.status == RunStatus.SUCCESS
        assert run.metrics.records_in == 3
        assert run.metrics.records_out == 2  # one filtered out

    @pytest.mark.asyncio
    async def test_validate_marks_invalid(self):
        config = PipelineConfig(
            name="validate-test",
            source={
                "name": "src",
                "type": "memory",
                "params": {
                    "records": [
                        {"id": 1, "name": "Alice"},
                        {"name": "No-ID"},              # missing required id
                    ]
                },
            },
            sink={"name": "snk", "type": "memory", "params": {}},
            processors=[
                {
                    "name": "validate",
                    "type": "validate",
                    "params": {"schema": {"id": {"type": "int", "required": True}}},
                }
            ],
            batch_size=5,
        )
        run = await execute_pipeline(config)
        assert run.status == RunStatus.SUCCESS
        assert run.metrics.records_failed == 1


# ---------------------------------------------------------------------------
# Metrics tests
# ---------------------------------------------------------------------------

class TestMetrics:
    def test_counter(self):
        m = MetricsRegistry()
        m.reset()
        m.inc("events", 5.0, pipeline="test")
        assert m.get_counter("events", pipeline="test") == 5.0

    def test_gauge(self):
        m = MetricsRegistry()
        m.reset()
        m.set_gauge("queue_depth", 42, worker="w1")
        assert m.get_gauge("queue_depth", worker="w1") == 42

    def test_timing_p99(self):
        m = MetricsRegistry()
        m.reset()
        for i in range(100):
            m.record_timing("latency", float(i))
        p99 = m.get_p99("latency")
        assert p99 is not None
        assert 95 <= p99 <= 99
