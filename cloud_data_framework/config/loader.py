"""
config/loader.py — Load and validate YAML pipeline configuration files.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml
from pydantic import BaseModel, Field, field_validator


# ---------------------------------------------------------------------------
# Pydantic models for pipeline YAML schema
# ---------------------------------------------------------------------------

class ConnectorConfig(BaseModel):
    name: str
    type: str                               # e.g. "s3", "kafka", "http"
    params: Dict[str, Any] = Field(default_factory=dict)


class ProcessorConfig(BaseModel):
    name: str
    type: str                               # e.g. "filter", "transform", "aggregate"
    params: Dict[str, Any] = Field(default_factory=dict)


class StepConfig(BaseModel):
    id: str
    processor: str                          # references a processor name
    depends_on: List[str] = Field(default_factory=list)


class PipelineConfig(BaseModel):
    name: str
    version: str = "1.0"
    description: str = ""
    source: ConnectorConfig
    sink: ConnectorConfig
    processors: List[ProcessorConfig] = Field(default_factory=list)
    steps: List[StepConfig] = Field(default_factory=list)
    batch_size: int = 100
    max_concurrency: int = 4
    retry: Dict[str, Any] = Field(default_factory=lambda: {
        "max_attempts": 3,
        "delay_seconds": 1.0,
        "backoff_factor": 2.0,
    })
    tags: Dict[str, str] = Field(default_factory=dict)

    @field_validator("batch_size")
    @classmethod
    def batch_size_positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("batch_size must be > 0")
        return v

    @field_validator("max_concurrency")
    @classmethod
    def concurrency_positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("max_concurrency must be > 0")
        return v


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------

class ConfigLoader:
    """Reads a YAML file and returns a validated PipelineConfig."""

    def __init__(self, config_dir: Optional[Path] = None) -> None:
        self.config_dir = config_dir or Path("config")

    def load(self, path: str | Path) -> PipelineConfig:
        filepath = Path(path)
        if not filepath.is_absolute():
            filepath = self.config_dir / filepath

        with open(filepath, "r", encoding="utf-8") as fh:
            raw: Dict[str, Any] = yaml.safe_load(fh)

        return PipelineConfig(**raw)

    def load_all(self) -> List[PipelineConfig]:
        configs: List[PipelineConfig] = []
        for yaml_file in sorted(self.config_dir.glob("*.yaml")):
            try:
                configs.append(self.load(yaml_file))
            except Exception as exc:
                print(f"[WARN] Skipping {yaml_file.name}: {exc}")
        return configs
