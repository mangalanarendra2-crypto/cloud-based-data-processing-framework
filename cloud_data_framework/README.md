# Cloud-Based Data Processing Framework

A modular, extensible framework for ingesting, processing, and routing data from multiple cloud sources.

## Architecture

```
cloud_data_framework/
├── core/           # Base classes and interfaces
├── processors/     # Data transformation engines
├── connectors/     # Cloud source/sink adapters (S3, GCS, Azure, Kafka)
├── pipeline/       # Pipeline orchestration and DAG runner
├── api/            # REST API server (FastAPI)
├── utils/          # Logging, metrics, retry helpers
├── config/         # YAML config loading and validation
└── tests/          # Unit and integration tests
```

## Quick Start

```bash
pip install -r requirements.txt

# Run a pipeline from YAML config
python -m cloud_data_framework.pipeline.runner --config config/sample_pipeline.yaml

# Start the REST API server
uvicorn cloud_data_framework.api.app:app --reload
```

## Features

- **Multi-source connectors**: S3, GCS, Azure Blob, Kafka, HTTP webhooks
- **Pluggable processors**: filter, transform, aggregate, enrich, validate
- **DAG-based pipelines**: define complex dependency graphs in YAML
- **Retry & backoff**: automatic fault-tolerant execution
- **Metrics & observability**: built-in Prometheus-compatible counters
- **REST API**: trigger, monitor, and cancel pipeline runs
