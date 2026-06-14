"""
api/app.py — REST API for the Cloud Data Processing Framework.

Endpoints:
    POST   /pipelines/run          — trigger a pipeline run
    GET    /pipelines/runs         — list all runs
    GET    /pipelines/runs/{id}    — get a specific run
    DELETE /pipelines/runs/{id}    — cancel a pending/running run
    GET    /metrics                — internal metrics snapshot
    GET    /health                 — liveness probe
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException
from pydantic import BaseModel

from cloud_data_framework.config.loader import ConfigLoader, PipelineConfig
from cloud_data_framework.core.context import RunStatus
from cloud_data_framework.pipeline.runner import (
    execute_pipeline,
    get_run,
    list_runs,
)
from cloud_data_framework.utils.helpers import get_logger, metrics

logger = get_logger(__name__)
app = FastAPI(
    title="Cloud Data Processing Framework",
    description="Ingest, transform, and route data across cloud sources.",
    version="1.0.0",
)

_loader = ConfigLoader()
_active_tasks: Dict[str, asyncio.Task] = {}


# ---------------------------------------------------------------------------
# Request / response schemas
# ---------------------------------------------------------------------------

class RunRequest(BaseModel):
    config_path: Optional[str] = None
    config_inline: Optional[Dict[str, Any]] = None


class RunResponse(BaseModel):
    run_id: str
    pipeline_name: str
    status: str


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
async def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
async def get_metrics() -> Dict[str, Any]:
    return metrics.snapshot()


@app.post("/pipelines/run", response_model=RunResponse, status_code=202)
async def trigger_run(
    req: RunRequest,
    background_tasks: BackgroundTasks,
) -> RunResponse:
    """
    Trigger a pipeline run asynchronously.

    Provide either `config_path` (a YAML file on the server) or
    `config_inline` (a raw pipeline config dict).
    """
    if req.config_inline:
        config = PipelineConfig(**req.config_inline)
    elif req.config_path:
        try:
            config = _loader.load(req.config_path)
        except FileNotFoundError:
            raise HTTPException(404, detail=f"Config not found: {req.config_path}")
        except Exception as exc:
            raise HTTPException(422, detail=f"Invalid config: {exc}")
    else:
        raise HTTPException(400, detail="Provide config_path or config_inline")

    # We start the run in the background so the HTTP response returns immediately.
    # The run ID is pre-allocated from the PipelineRun created inside execute_pipeline.
    # We use a wrapper to capture the task reference.
    async def _run_wrapper() -> None:
        run = await execute_pipeline(config)
        _active_tasks.pop(run.run_id, None)

    # Create a temporary run placeholder to return the ID
    from cloud_data_framework.core.context import PipelineRun
    placeholder = PipelineRun(pipeline_name=config.name)
    from cloud_data_framework.pipeline.runner import _RUN_REGISTRY
    _RUN_REGISTRY[placeholder.run_id] = placeholder

    async def _real_run() -> None:
        # Replace placeholder with a proper run
        from cloud_data_framework.pipeline.runner import _RUN_REGISTRY
        _RUN_REGISTRY.pop(placeholder.run_id, None)
        await execute_pipeline(config)

    task = asyncio.create_task(_real_run())
    _active_tasks[placeholder.run_id] = task

    return RunResponse(
        run_id=placeholder.run_id,
        pipeline_name=config.name,
        status=RunStatus.PENDING.value,
    )


@app.get("/pipelines/runs")
async def runs_list() -> Dict[str, Any]:
    return {"runs": list_runs()}


@app.get("/pipelines/runs/{run_id}")
async def run_detail(run_id: str) -> Dict[str, Any]:
    run = get_run(run_id)
    if run is None:
        raise HTTPException(404, detail=f"Run '{run_id}' not found")
    return run.to_dict()


@app.delete("/pipelines/runs/{run_id}", status_code=200)
async def cancel_run(run_id: str) -> Dict[str, str]:
    task = _active_tasks.get(run_id)
    run = get_run(run_id)
    if run is None:
        raise HTTPException(404, detail=f"Run '{run_id}' not found")
    if task and not task.done():
        task.cancel()
        run.cancel()
        _active_tasks.pop(run_id, None)
        return {"message": f"Run '{run_id}' cancelled"}
    return {"message": f"Run '{run_id}' is already {run.status.value}"}
