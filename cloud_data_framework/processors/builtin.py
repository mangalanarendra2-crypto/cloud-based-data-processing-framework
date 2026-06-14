"""
processors/builtin.py — Ready-to-use data transformation processors.

Each processor is stateless: given a DataRecord it returns a (possibly
empty, possibly expanded) list of DataRecord objects.
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Dict, List, Optional

from cloud_data_framework.core.base import BaseProcessor, DataRecord
from cloud_data_framework.utils.helpers import get_logger

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# 1. Filter
# ---------------------------------------------------------------------------

class FilterProcessor(BaseProcessor):
    """
    Drop records that do not match a predicate.

    Config keys:
        field      (str)  — dot-notation path into a JSON payload  (e.g. "user.age")
        operator   (str)  — eq | ne | gt | gte | lt | lte | contains | regex
        value      (Any)  — comparison target
        drop_on_error (bool, default True) — drop record when field is missing
    """

    OPERATORS: Dict[str, Callable[[Any, Any], bool]] = {
        "eq":       lambda a, b: a == b,
        "ne":       lambda a, b: a != b,
        "gt":       lambda a, b: a > b,
        "gte":      lambda a, b: a >= b,
        "lt":       lambda a, b: a < b,
        "lte":      lambda a, b: a <= b,
        "contains": lambda a, b: b in a,
        "regex":    lambda a, b: bool(re.search(b, str(a))),
    }

    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(name, config)
        self.field: str = self.config["field"]
        self.operator: str = self.config.get("operator", "eq")
        self.value: Any = self.config["value"]
        self.drop_on_error: bool = self.config.get("drop_on_error", True)

        if self.operator not in self.OPERATORS:
            raise ValueError(
                f"Unknown operator '{self.operator}'. "
                f"Choose from: {list(self.OPERATORS)}"
            )

    async def process(self, record: DataRecord) -> List[DataRecord]:
        try:
            actual = self._get_field(record.payload, self.field)
            fn = self.OPERATORS[self.operator]
            return [record] if fn(actual, self.value) else []
        except (KeyError, TypeError) as exc:
            if self.drop_on_error:
                logger.debug("FilterProcessor dropping record %s: %s", record.record_id, exc)
                return []
            return [record.with_error(f"filter error: {exc}")]

    @staticmethod
    def _get_field(payload: Any, path: str) -> Any:
        parts = path.split(".")
        node = payload
        for part in parts:
            if isinstance(node, dict):
                node = node[part]
            elif isinstance(node, (list, tuple)):
                node = node[int(part)]
            else:
                raise KeyError(f"Cannot traverse '{part}' on {type(node).__name__}")
        return node


# ---------------------------------------------------------------------------
# 2. Field mapper / transformer
# ---------------------------------------------------------------------------

class TransformProcessor(BaseProcessor):
    """
    Remap, rename, and compute fields in a JSON payload.

    Config keys:
        mappings (list of dicts):
            source (str)  — dot-notation source field
            target (str)  — dot-notation target field (created / overwritten)
            cast   (str)  — optional: str | int | float | bool | json
        drop_unmapped (bool, default False) — keep only target fields
    """

    CASTS: Dict[str, Callable[[Any], Any]] = {
        "str":   str,
        "int":   int,
        "float": float,
        "bool":  lambda v: v if isinstance(v, bool) else str(v).lower() in ("1", "true", "yes"),
        "json":  json.loads,
    }

    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(name, config)
        self.mappings: List[Dict[str, str]] = self.config.get("mappings", [])
        self.drop_unmapped: bool = self.config.get("drop_unmapped", False)

    async def process(self, record: DataRecord) -> List[DataRecord]:
        try:
            payload = record.payload
            new_payload: Dict[str, Any] = {} if self.drop_unmapped else dict(payload)
            for mapping in self.mappings:
                src = mapping["source"]
                tgt = mapping["target"]
                cast_name = mapping.get("cast")
                value = FilterProcessor._get_field(payload, src)
                if cast_name:
                    value = self.CASTS[cast_name](value)
                self._set_field(new_payload, tgt, value)
            return [DataRecord(
                payload=new_payload,
                format=record.format,
                source=record.source,
                timestamp=record.timestamp,
                record_id=record.record_id,
                metadata=record.metadata,
                errors=record.errors,
            )]
        except Exception as exc:
            return [record.with_error(f"transform error: {exc}")]

    @staticmethod
    def _set_field(payload: Dict[str, Any], path: str, value: Any) -> None:
        parts = path.split(".")
        node = payload
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = value


# ---------------------------------------------------------------------------
# 3. Schema validator
# ---------------------------------------------------------------------------

class ValidateProcessor(BaseProcessor):
    """
    Mark records that are missing required fields or fail type checks.

    Config keys:
        schema (dict): field_name → {"type": "str|int|float|bool|list|dict", "required": true}
        on_error (str): "mark" (default) | "drop"
    """

    TYPE_MAP: Dict[str, type] = {
        "str": str, "int": int, "float": float,
        "bool": bool, "list": list, "dict": dict,
    }

    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(name, config)
        self.schema: Dict[str, Dict[str, Any]] = self.config.get("schema", {})
        self.on_error: str = self.config.get("on_error", "mark")

    async def process(self, record: DataRecord) -> List[DataRecord]:
        errors: List[str] = []
        payload = record.payload if isinstance(record.payload, dict) else {}

        for field_name, rules in self.schema.items():
            required = rules.get("required", False)
            expected_type = rules.get("type")

            if field_name not in payload:
                if required:
                    errors.append(f"Missing required field: '{field_name}'")
                continue

            if expected_type:
                py_type = self.TYPE_MAP.get(expected_type)
                if py_type and not isinstance(payload[field_name], py_type):
                    errors.append(
                        f"Field '{field_name}': expected {expected_type}, "
                        f"got {type(payload[field_name]).__name__}"
                    )

        if errors:
            marked = record
            for err in errors:
                marked = marked.with_error(err)
            if self.on_error == "drop":
                logger.debug("ValidateProcessor dropping record %s", record.record_id)
                return []
            return [marked]
        return [record]


# ---------------------------------------------------------------------------
# 4. Aggregator (count / sum / average per key)
# ---------------------------------------------------------------------------

class AggregateProcessor(BaseProcessor):
    """
    Stateful window aggregation — flushes when the batch ends.

    Config keys:
        group_by (str)          — field to group on
        agg_field (str)         — numeric field to aggregate
        agg_func (str)          — count | sum | avg | min | max
        flush_every (int, 100)  — flush accumulated result every N records
    """

    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(name, config)
        self.group_by: str = self.config.get("group_by", "_all")
        self.agg_field: str = self.config.get("agg_field", "value")
        self.agg_func: str = self.config.get("agg_func", "count")
        self.flush_every: int = self.config.get("flush_every", 100)
        self._buckets: Dict[str, List[float]] = {}
        self._seen: int = 0

    async def process(self, record: DataRecord) -> List[DataRecord]:
        payload = record.payload if isinstance(record.payload, dict) else {}
        key = str(payload.get(self.group_by, "_all"))
        value = float(payload.get(self.agg_field, 1))
        self._buckets.setdefault(key, []).append(value)
        self._seen += 1

        if self._seen >= self.flush_every:
            return self._flush(record)
        return []

    def _flush(self, last_record: DataRecord) -> List[DataRecord]:
        results: List[DataRecord] = []
        for key, values in self._buckets.items():
            if self.agg_func == "count":
                agg_value = len(values)
            elif self.agg_func == "sum":
                agg_value = sum(values)
            elif self.agg_func == "avg":
                agg_value = sum(values) / len(values)
            elif self.agg_func == "min":
                agg_value = min(values)
            elif self.agg_func == "max":
                agg_value = max(values)
            else:
                agg_value = len(values)

            results.append(DataRecord(
                payload={
                    self.group_by: key,
                    f"{self.agg_func}_{self.agg_field}": agg_value,
                    "window_size": len(values),
                },
                source=last_record.source,
                metadata={"aggregated": True, "processor": self.name},
            ))
        self._buckets.clear()
        self._seen = 0
        return results


# ---------------------------------------------------------------------------
# Registry — maps type strings from YAML to classes
# ---------------------------------------------------------------------------

PROCESSOR_REGISTRY: Dict[str, type] = {
    "filter":    FilterProcessor,
    "transform": TransformProcessor,
    "validate":  ValidateProcessor,
    "aggregate": AggregateProcessor,
}


def build_processor(type_: str, name: str, params: Dict[str, Any]) -> BaseProcessor:
    """Instantiate a processor by its registry key."""
    cls = PROCESSOR_REGISTRY.get(type_)
    if cls is None:
        raise ValueError(
            f"Unknown processor type '{type_}'. "
            f"Available: {list(PROCESSOR_REGISTRY)}"
        )
    return cls(name=name, config=params)
