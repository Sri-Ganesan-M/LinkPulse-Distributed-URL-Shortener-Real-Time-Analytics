"""OpenTelemetry setup and small helpers shared by LinkPulse components."""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator
from weakref import WeakSet

from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.propagators.textmap import CarrierT
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Span, Status, StatusCode
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

logger = logging.getLogger(__name__)
_provider: TracerProvider | None = None
_instrumented_apps: WeakSet[Any] = WeakSet()


def get_tracer(name: str = "linkpulse"):
    return trace.get_tracer(name)


def _resource_attributes() -> dict[str, str]:
    attributes = {"service.name": os.getenv("OTEL_SERVICE_NAME", "linkpulse-api")}
    raw = os.getenv("OTEL_RESOURCE_ATTRIBUTES", "")
    for item in raw.split(","):
        key, separator, value = item.partition("=")
        if separator and key.strip() and value.strip():
            attributes[key.strip()] = value.strip()
    attributes.setdefault("deployment.environment", os.getenv("ENVIRONMENT", "development"))
    return attributes


def configure_tracing(app=None) -> TracerProvider:
    """Initialize one SDK provider per process and instrument each app once."""
    global _provider

    if _provider is None:
        endpoint = os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or os.getenv(
            "OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317"
        )
        _provider = TracerProvider(resource=Resource.create(_resource_attributes()))
        exporters = os.getenv("OTEL_TRACES_EXPORTER", "otlp").lower()
        if exporters == "otlp":
            _provider.add_span_processor(
                BatchSpanProcessor(
                    OTLPSpanExporter(
                        endpoint=endpoint,
                        insecure=not endpoint.startswith("https://"),
                    )
                )
            )
        elif exporters != "none":
            raise ValueError("OTEL_TRACES_EXPORTER supports 'otlp' or 'none'")
        trace.set_tracer_provider(_provider)
        propagate.set_global_textmap(TraceContextTextMapPropagator())

    if app is not None and app not in _instrumented_apps:
        @app.middleware("http")
        async def redact_http_target(request, call_next):
            response = await call_next(request)
            span = trace.get_current_span()
            if span.is_recording():
                route = request.scope.get("route")
                path = getattr(route, "path_format", None) or request.url.path
                server = request.scope.get("server")
                authority = server[0] if server else request.url.hostname
                safe_url = f"{request.url.scheme}://{authority}{path}"
                # The ASGI instrumentation records the raw URL early in request
                # processing. Replace it after routing, before the server span ends.
                span.set_attribute("http.target", path)
                span.set_attribute("http.url", safe_url)
                span.set_attribute("url.query", "")
                span.set_attribute("url.full", safe_url)
            return response

        FastAPIInstrumentor.instrument_app(
            app,
            tracer_provider=_provider,
            excluded_urls=os.getenv(
                "OTEL_PYTHON_FASTAPI_EXCLUDED_URLS", r".*/health/(live|ready),.*/metrics"
            ),
        )
        _instrumented_apps.add(app)

    return _provider


@asynccontextmanager
async def traced_operation(
    name: str,
    *,
    component: str,
    attributes: dict[str, Any] | None = None,
) -> AsyncIterator[Span]:
    """Create a span around one real operation, recording failures consistently."""
    tracer = get_tracer()
    with tracer.start_as_current_span(name) as span:
        span.set_attribute("app.component", component)
        if attributes:
            for key, value in attributes.items():
                if value is not None:
                    span.set_attribute(key, value)
        try:
            yield span
        except Exception as exc:
            span.set_attribute("error.type", type(exc).__name__)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            raise


def inject_trace_context() -> dict[str, str]:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def extract_trace_context(carrier: CarrierT | None) -> Context:
    return propagate.extract(carrier or {})


def mark_span_error(span: Span, exc: BaseException) -> None:
    span.set_attribute("error.type", type(exc).__name__)
    span.set_status(Status(StatusCode.ERROR, type(exc).__name__))


def shutdown_tracing(provider: TracerProvider) -> None:
    """Flush queued batches before closing the process-wide provider."""
    try:
        provider.force_flush(timeout_millis=5000)
    finally:
        provider.shutdown()
