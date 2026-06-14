"""
core/context.py — Pipeline execution context and run-state tracking.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional
from uuid import uuid4


class RunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class RunMetrics:
    records_in: int = 0
    records_out: int = 0
    records_failed: int = 0
    bytes_processed: int = 0
    processing_time_ms: float = 0.0

    @property
    def success_rate(self) -> float:
        if self.records_in == 0:
            return 1.0
        return (self.records_in - self.records_failed) / self.records_in


@dataclass
class PipelineRun:
    """Tracks the lifecycle of a single pipeline execution."""

    pipeline_name: str
    run_id: str = field(default_factory=lambda: str(uuid4()))
    status: RunStatus = RunStatus.PENDING
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    metrics: RunMetrics = field(default_factory=RunMetrics)
    error: Optional[str] = None
    extra: Dict[str, Any] = field(default_factory=dict)

    def start(self) -> None:
        self.status = RunStatus.RUNNING
        self.started_at = datetime.utcnow()

    def succeed(self) -> None:
        self.status = RunStatus.SUCCESS
        self.finished_at = datetime.utcnow()
        if self.started_at:
            delta = (self.finished_at - self.started_at).total_seconds() * 1000
            self.metrics.processing_time_ms = delta

    def fail(self, error: str) -> None:
        self.status = RunStatus.FAILED
        self.finished_at = datetime.utcnow()
        self.error = error

    def cancel(self) -> None:
        self.status = RunStatus.CANCELLED
        self.finished_at = datetime.utcnow()

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.started_at and self.finished_at:
            return (self.finished_at - self.started_at).total_seconds()
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "status": self.status.value,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "duration_seconds": self.duration_seconds,
            "error": self.error,
            "metrics": {
                "records_in": self.metrics.records_in,
                "records_out": self.metrics.records_out,
                "records_failed": self.metrics.records_failed,
                "bytes_processed": self.metrics.bytes_processed,
                "success_rate": round(self.metrics.success_rate, 4),
            },
        }
