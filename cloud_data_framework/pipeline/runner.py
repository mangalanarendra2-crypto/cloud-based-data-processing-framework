"""
pipeline/runner.py — Assembles a pipeline from config and executes it.

Flow:
    Source → [Processor chain] → Sink

Processors are applied in the order defined in the YAML 'steps' list.
If no steps are defined, processors are applied in declaration order.
The runner supports batched processing and bounded concurrency via a semaphore.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

from cloud_data_framework.config.loader import ConfigLoader, PipelineConfig
from cloud_data_framework.connectors.cloud import build_sink, build_source
from cloud_data_framework.core.base import DataRecord, SinkConnector, SourceConnector
from cloud_data_framework.core.context import PipelineRun, RunStatus
from cloud_data_framework.processors.builtin import build_processor, BaseProcessor
from cloud_data_framework.utils.helpers import Timer, get_logger, metrics

logger = get_logger(__name__)

# Global registry of active runs (in-process; replace with Redis for multi-worker)
_RUN_REGISTRY: Dict[str, PipelineRun] = {}


async def _apply_processors(
    record: DataRecord,
    processors: List[BaseProcessor],
) -> List[DataRecord]:
    """Run a single record through the processor chain (sequentially)."""
    current: List[DataRecord] = [record]
    for proc in processors:
        next_batch: List[DataRecord] = []
        for r in current:
            results = await proc.process(r)
            next_batch.extend(results)
        current = next_batch
        if not current:
            break  # all records were filtered out
    return current


async def _process_batch(
    batch: List[DataRecord],
    processors: List[BaseProcessor],
    sink: SinkConnector,
    run: PipelineRun,
    semaphore: asyncio.Semaphore,
) -> None:
    """Process a batch of records and write survivors to the sink."""
    async with semaphore:
        out_records: List[DataRecord] = []
        for record in batch:
            processed = await _apply_processors(record, processors)
            out_records.extend(processed)

        run.metrics.records_in += len(batch)
        run.metrics.records_out += len(out_records)
        run.metrics.records_failed += sum(1 for r in out_records if not r.is_valid)

        await sink.write_batch(out_records)

        metrics.inc("pipeline_records_in",  len(batch),      pipeline=run.pipeline_name)
        metrics.inc("pipeline_records_out", len(out_records), pipeline=run.pipeline_name)


async def execute_pipeline(config: PipelineConfig) -> PipelineRun:
    """
    Build the source / processors / sink from the config and run the pipeline.
    Returns a completed (or failed) PipelineRun.
    """
    run = PipelineRun(pipeline_name=config.name)
    _RUN_REGISTRY[run.run_id] = run

    logger.info("Starting pipeline '%s' (run=%s)", config.name, run.run_id)
    run.start()
    metrics.inc("pipeline_starts", pipeline=config.name)

    # Build processors
    proc_map: Dict[str, BaseProcessor] = {
        p.name: build_processor(p.type, p.name, p.params)
        for p in config.processors
    }

    # Determine processing order from steps (or declaration order)
    if config.steps:
        ordered_procs: List[BaseProcessor] = []
        for step in config.steps:
            ordered_procs.append(proc_map[step.processor])
    else:
        ordered_procs = list(proc_map.values())

    # Build connectors
    source: SourceConnector = build_source(
        config.source.type, config.source.name, config.source.params
    )
    sink: SinkConnector = build_sink(
        config.sink.type, config.sink.name, config.sink.params
    )

    semaphore = asyncio.Semaphore(config.max_concurrency)
    batch: List[DataRecord] = []
    tasks: List[asyncio.Task] = []

    try:
        async with source, sink:
            with Timer("pipeline_duration", pipeline=config.name):
                async for record in source.read():
                    batch.append(record)
                    if len(batch) >= config.batch_size:
                        task = asyncio.create_task(
                            _process_batch(batch[:], ordered_procs, sink, run, semaphore)
                        )
                        tasks.append(task)
                        batch.clear()

                # Flush remaining records
                if batch:
                    task = asyncio.create_task(
                        _process_batch(batch[:], ordered_procs, sink, run, semaphore)
                    )
                    tasks.append(task)

                await asyncio.gather(*tasks)

        run.succeed()
        logger.info(
            "Pipeline '%s' finished — in=%d out=%d failed=%d (%.2fs)",
            config.name,
            run.metrics.records_in,
            run.metrics.records_out,
            run.metrics.records_failed,
            run.duration_seconds or 0,
        )
        metrics.inc("pipeline_successes", pipeline=config.name)

    except Exception as exc:
        run.fail(str(exc))
        logger.exception("Pipeline '%s' failed: %s", config.name, exc)
        metrics.inc("pipeline_failures", pipeline=config.name)

    return run


def get_run(run_id: str) -> Optional[PipelineRun]:
    return _RUN_REGISTRY.get(run_id)


def list_runs() -> List[Dict[str, Any]]:
    return [r.to_dict() for r in _RUN_REGISTRY.values()]


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="Cloud Data Processing Framework")
    parser.add_argument("--config", required=True, help="Path to pipeline YAML config")
    args = parser.parse_args()

    loader = ConfigLoader()
    try:
        cfg = loader.load(args.config)
    except Exception as e:
        print(f"[ERROR] Failed to load config: {e}", file=sys.stderr)
        sys.exit(1)

    completed_run = asyncio.run(execute_pipeline(cfg))
    print(f"\nRun summary:")
    import json
    print(json.dumps(completed_run.to_dict(), indent=2))
    sys.exit(0 if completed_run.status == RunStatus.SUCCESS else 1)
