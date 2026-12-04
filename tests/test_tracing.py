import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from sqlalchemy import create_engine, text

from url_shorten_project.core import tracing


def make_provider():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def finished_spans(provider, exporter):
    provider.force_flush()
    return exporter.get_finished_spans()


def test_fastapi_request_creates_route_span_without_query_values():
    provider, exporter = make_provider()
    app = FastAPI()

    @app.get("/probe")
    async def probe():
        return {"ok": True}

    with patch.object(tracing, "_provider", provider):
        tracing.configure_tracing(app)
    with TestClient(app) as client:
        assert client.get("/probe?token=private-value").status_code == 200

    spans = finished_spans(provider, exporter)
    server_span = next(span for span in spans if span.kind.name == "SERVER")
    assert server_span.attributes.get("http.request.method", server_span.attributes.get("http.method")) == "GET"
    assert server_span.attributes.get("http.route") == "/probe"
    assert server_span.attributes.get("http.status_code") == 200
    assert all("private-value" not in str(value) for value in server_span.attributes.values())
    provider.shutdown()


@pytest.mark.asyncio
async def test_redis_get_creates_span():
    from url_shorten_project.services.cache_service import get_cached_url

    provider, exporter = make_provider()
    class FakeRedis:
        async def get(self, key):
            return json.dumps({"original_url": "https://example.com", "is_active": True, "expires_at": None})

    with patch.object(tracing, "get_tracer", lambda name="test": provider.get_tracer(name)):
        result = await get_cached_url(FakeRedis(), "abc")
    assert result["is_active"] is True
    span = next(span for span in finished_spans(provider, exporter) if span.name == "Redis GET")
    assert span.attributes["db.operation"] == "GET"
    assert span.attributes["cache.result"] == "hit"
    provider.shutdown()


def test_async_sqlalchemy_engine_events_create_query_spans_and_capture_errors():
    from url_shorten_project.core.sqlalchemy_tracing import instrument_async_engine

    provider, exporter = make_provider()
    sync_engine = create_engine("sqlite://")
    instrument_async_engine(SimpleNamespace(sync_engine=sync_engine))
    with patch("url_shorten_project.core.sqlalchemy_tracing.get_tracer", lambda name="test": provider.get_tracer(name)):
        with sync_engine.begin() as connection:
            connection.execute(text("CREATE TABLE urls (id INTEGER)"))
            connection.execute(text("SELECT * FROM urls"))
            with pytest.raises(Exception):
                connection.execute(text("SELECT * FROM missing_table"))
    spans = finished_spans(provider, exporter)
    query_span = next(span for span in spans if span.name == "SELECT urls")
    assert query_span.attributes["db.system"] == "postgresql"
    failed = next(span for span in spans if span.name == "SELECT missing_table")
    assert failed.status.status_code is StatusCode.ERROR
    sync_engine.dispose()
    provider.shutdown()


@pytest.mark.asyncio
async def test_kafka_enqueue_and_publish_propagate_trace_context():
    from url_shorten_project.infrastructure.kafka import producer as producer_module

    provider, exporter = make_provider()

    class FakeProducer:
        def __init__(self):
            self.headers = None

        async def send_and_wait(self, topic, payload, headers=None):
            self.headers = headers

    publisher = producer_module.ClickEventPublisher()
    fake_producer = FakeProducer()
    publisher.producer = fake_producer
    with patch.object(producer_module, "get_tracer", lambda name="test": provider.get_tracer(name)):
        with provider.get_tracer("test").start_as_current_span("HTTP Request"):
            assert publisher.enqueue("abc") is True
            import asyncio
            publisher.worker_task = asyncio.create_task(publisher._process_events())
        await publisher.queue.join()
        publisher.worker_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await publisher.worker_task

    spans = finished_spans(provider, exporter)
    enqueue = next(span for span in spans if span.name == "Kafka Event Enqueue")
    publish = next(span for span in spans if span.name == "Kafka Publish")
    assert publish.parent.span_id == enqueue.context.span_id
    assert any(key == "traceparent" for key, _ in fake_producer.headers)
    provider.shutdown()


@pytest.mark.asyncio
async def test_consumer_extracts_producer_context_and_processes_click_event():
    from url_shorten_project.schemas.click_event import ClickEvent
    from url_shorten_project.workers import click_consumer

    provider, exporter = make_provider()
    tracer = provider.get_tracer("test")
    with tracer.start_as_current_span("Kafka Publish") as producer_span:
        carrier = tracing.inject_trace_context()
    headers = [(key, value.encode()) for key, value in carrier.items()]
    event = ClickEvent(short_code="abc")
    fake_consumer = SimpleNamespace(
        consumer=SimpleNamespace(commit=AsyncMock()), send_to_dlq=AsyncMock()
    )
    message = SimpleNamespace(
        value=event.model_dump_json().encode(), headers=headers,
        topic="linkpulse.clicks", partition=0,
    )
    with (
        patch.object(click_consumer, "get_tracer", lambda name="test": provider.get_tracer(name)),
        patch.object(click_consumer, "insert_click_event", new_callable=AsyncMock) as insert,
    ):
        await click_consumer.process_message(fake_consumer, message, object())

    spans = finished_spans(provider, exporter)
    consumer_span = next(span for span in spans if span.name == "Kafka Consumer Process")
    assert consumer_span.parent.span_id == producer_span.get_span_context().span_id
    insert.assert_awaited_once()
    assert fake_consumer.consumer.commit.await_count == 1
    provider.shutdown()


@pytest.mark.asyncio
async def test_clickhouse_insert_span_and_error_status():
    from url_shorten_project.repositories.clickhouse_repository import insert_click_event
    from url_shorten_project.schemas.click_event import ClickEvent

    provider, exporter = make_provider()
    client = SimpleNamespace(insert=AsyncMock(side_effect=RuntimeError("offline")))
    with patch.object(tracing, "get_tracer", lambda name="test": provider.get_tracer(name)):
        with pytest.raises(RuntimeError):
            await insert_click_event(client, ClickEvent(short_code="abc"))
    span = next(span for span in finished_spans(provider, exporter) if span.name == "ClickHouse INSERT")
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["db.sql.table"] == "click_events"
    provider.shutdown()


@pytest.mark.asyncio
async def test_clickhouse_analytics_select_creates_span():
    from url_shorten_project.repositories.analytics_repository import get_analytics_overview

    provider, exporter = make_provider()
    result = SimpleNamespace(result_rows=[(5, 2, 1)])
    client = SimpleNamespace(query=AsyncMock(return_value=result))
    with patch.object(tracing, "get_tracer", lambda name="test": provider.get_tracer(name)):
        overview = await get_analytics_overview(client)
    span = next(span for span in finished_spans(provider, exporter) if span.name == "ClickHouse SELECT")
    assert overview["total_clicks"] == 5
    assert span.attributes["db.operation"] == "SELECT"
    provider.shutdown()


def test_trace_context_is_w3c_and_provider_flushes_before_shutdown():
    provider, exporter = make_provider()
    with provider.get_tracer("test").start_as_current_span("parent"):
        carrier = tracing.inject_trace_context()
        extracted = tracing.extract_trace_context(carrier)
        with provider.get_tracer("test").start_as_current_span("child", context=extracted):
            pass
    spans = finished_spans(provider, exporter)
    parent = next(span for span in spans if span.name == "parent")
    child = next(span for span in spans if span.name == "child")
    assert "traceparent" in carrier
    assert child.parent.span_id == parent.context.span_id
    provider.shutdown()

    fake_provider = SimpleNamespace(force_flush=Mock(), shutdown=Mock())
    tracing.shutdown_tracing(fake_provider)
    fake_provider.force_flush.assert_called_once_with(timeout_millis=5000)
    fake_provider.shutdown.assert_called_once_with()
