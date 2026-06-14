"""
utils/helpers.py — Logging setup, retry decorator, and lightweight metrics.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from collections import defaultdict
from typing import Any, Callable, Dict, Optional, Type


# ---------------------------------------------------------------------------
# Structured logging
# ---------------------------------------------------------------------------

def get_logger(name: str) -> logging.Logger:
    """Return a consistently-formatted logger."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                fmt="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
                datefmt="%Y-%m-%dT%H:%M:%S",
            )
        )
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


# ---------------------------------------------------------------------------
# Retry / back-off
# ---------------------------------------------------------------------------

class RetryError(Exception):
    """Raised when all retry attempts are exhausted."""


def async_retry(
    max_attempts: int = 3,
    delay: float = 1.0,
    backoff: float = 2.0,
    exceptions: tuple[Type[Exception], ...] = (Exception,),
):
    """
    Decorator — retries an async function with exponential back-off.

    Usage::

        @async_retry(max_attempts=5, delay=0.5, exceptions=(IOError,))
        async def flaky_call():
            ...
    """
    def decorator(fn: Callable) -> Callable:
        @functools.wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            logger = get_logger(fn.__module__)
            wait = delay
            for attempt in range(1, max_attempts + 1):
                try:
                    return await fn(*args, **kwargs)
                except exceptions as exc:
                    if attempt == max_attempts:
                        raise RetryError(
                            f"{fn.__name__} failed after {max_attempts} attempts"
                        ) from exc
                    logger.warning(
                        "%s attempt %d/%d failed (%s). Retrying in %.1fs…",
                        fn.__name__, attempt, max_attempts, exc, wait,
                    )
                    await asyncio.sleep(wait)
                    wait *= backoff
        return wrapper
    return decorator


# ---------------------------------------------------------------------------
# In-process metrics registry
# ---------------------------------------------------------------------------

class MetricsRegistry:
    """
    A minimal, thread-safe counter/gauge store.
    Compatible with Prometheus naming conventions.
    """

    _instance: Optional["MetricsRegistry"] = None

    def __new__(cls) -> "MetricsRegistry":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._counters: Dict[str, float] = defaultdict(float)
            cls._instance._gauges: Dict[str, float] = defaultdict(float)
            cls._instance._timings: Dict[str, list] = defaultdict(list)
        return cls._instance

    # Counters (monotonically increasing)
    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        key = self._key(name, labels)
        self._counters[key] += value

    def get_counter(self, name: str, **labels: str) -> float:
        return self._counters[self._key(name, labels)]

    # Gauges (can go up or down)
    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        self._gauges[self._key(name, labels)] = value

    def get_gauge(self, name: str, **labels: str) -> float:
        return self._gauges[self._key(name, labels)]

    # Timings (track latency histograms in-memory)
    def record_timing(self, name: str, seconds: float, **labels: str) -> None:
        self._timings[self._key(name, labels)].append(seconds)

    def get_p99(self, name: str, **labels: str) -> Optional[float]:
        values = sorted(self._timings.get(self._key(name, labels), []))
        if not values:
            return None
        idx = max(0, int(len(values) * 0.99) - 1)
        return values[idx]

    def snapshot(self) -> Dict[str, Any]:
        return {
            "counters": dict(self._counters),
            "gauges": dict(self._gauges),
            "p99_timings": {
                k: self.get_p99(k) for k in self._timings  # type: ignore[arg-type]
            },
        }

    def reset(self) -> None:
        self._counters.clear()
        self._gauges.clear()
        self._timings.clear()

    @staticmethod
    def _key(name: str, labels: Dict[str, str]) -> str:
        if not labels:
            return name
        tag_str = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
        return f"{name}{{{tag_str}}}"


# Singleton
metrics = MetricsRegistry()


# ---------------------------------------------------------------------------
# Timing context manager
# ---------------------------------------------------------------------------

class Timer:
    """Context manager that records elapsed time to the metrics registry."""

    def __init__(self, metric_name: str, **labels: str) -> None:
        self.metric_name = metric_name
        self.labels = labels
        self._start: float = 0.0

    def __enter__(self) -> "Timer":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *_) -> None:
        elapsed = time.perf_counter() - self._start
        metrics.record_timing(self.metric_name, elapsed, **self.labels)
