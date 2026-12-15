"""Bounded dimensions and allowlisted trace attributes only."""

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import Counter, Gauge, Histogram

requests = Counter("llm_requests_total", "Logical requests", ["outcome"])
duration = Histogram(
    "llm_request_duration_seconds",
    "Request duration including stream",
    buckets=(0.01, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 60, 120, 600),
)
tokens = Counter("llm_tokens_total", "Reported tokens", ["provider", "direction"])
errors = Counter("llm_provider_errors_total", "Upstream failures", ["provider", "reason"])
latency = Histogram("llm_provider_latency_seconds", "Attempt seconds", ["provider"])
fallbacks = Counter("llm_fallback_attempts_total", "Additional dispatches", ["provider"])
health = Gauge("llm_provider_health", "Route eligible", ["provider"])
budget = Gauge("llm_budget_usage", "Highest committed plus held share", ["period"])
limits = Counter("llm_rate_limit_exceeded_total", "Rejected by quota", ["reason"])
active = Gauge("llm_active_requests", "Admitted requests")
first = Histogram("llm_first_token_seconds", "Time to first content", ["provider"])
pending = Gauge("llm_pending_age_seconds", "Oldest unresolved dispatch in seconds")
degraded = Counter("llm_degraded_total", "State or cleanup failure", ["stage"])


def configure(endpoint: str | None) -> TracerProvider:
    for name in ("httpx", "httpcore", "urllib3", "opentelemetry", "sqlalchemy.engine"):
        logging.getLogger(name).setLevel(logging.CRITICAL)
    tp = TracerProvider(resource=Resource.create({"service.name": "llm-gateway"}))
    if endpoint:
        exporter = OTLPSpanExporter(endpoint=endpoint.rstrip("/") + "/v1/traces", timeout=3)
        tp.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=500))
    return tp


@contextmanager
def span(tracer: trace.Tracer, name: str, **attributes: Any) -> Iterator[trace.Span]:
    with tracer.start_as_current_span(
        name, attributes=attributes, record_exception=False, set_status_on_exception=False
    ) as s:
        try:
            yield s
        except BaseException:
            s.set_status(trace.StatusCode.ERROR)
            raise


def trace_id() -> str:
    return format(trace.get_current_span().get_span_context().trace_id, "032x")


def log(event: str, **values: Any) -> None:
    print(
        json.dumps({"event": event, "trace_id": trace_id(), **values}, separators=(",", ":")),
        flush=True,
    )
