import asyncio
import json
import logging

from aiokafka.errors import KafkaError
from pydantic import ValidationError

from url_shorten_project.infrastructure.kafka.consumer import ClickEventConsumer
from url_shorten_project.infrastructure.database.session import AsyncSessionLocal

from url_shorten_project.repositories.click_event_repository import save_click_event

from url_shorten_project.schemas.click_event import ClickEvent

from url_shorten_project.repositories.clickhouse_repository import ( insert_click_event,)

from url_shorten_project.infrastructure.clickhouse.client import (create_clickhouse_client,)
from opentelemetry.trace import SpanKind
from url_shorten_project.core.tracing import (
    configure_tracing,
    extract_trace_context,
    get_tracer,
    mark_span_error,
    shutdown_tracing,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)


async def process_message(consumer, message, clickhouse_client):

    raw_message = message.value
    carrier = {}
    for key, value in (message.headers or []):
        if value is None:
            continue
        try:
            carrier[key] = value.decode("ascii")
        except UnicodeDecodeError:
            logger.warning("Ignoring malformed trace header on Kafka message")
    parent_context = extract_trace_context(carrier)
    tracer = get_tracer()

    with tracer.start_as_current_span(
        "Kafka Consumer Process", context=parent_context, kind=SpanKind.CONSUMER
    ) as span:
        span.set_attribute("app.component", "kafka")
        span.set_attribute("messaging.destination", message.topic)
        span.set_attribute("messaging.kafka.partition", message.partition)
        try:
            try:
                with tracer.start_as_current_span("Deserialize Event") as deserialize_span:
                    deserialize_span.set_attribute("app.component", "click_event")
                    event_data = json.loads(raw_message.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                mark_span_error(span, exc)
                span.set_attribute("messaging.process.result", "invalid")
                await consumer.send_to_dlq(raw_message, str(exc))
                with tracer.start_as_current_span("Kafka Consumer Commit"):
                    await consumer.consumer.commit()
                return

            try:
                with tracer.start_as_current_span("Validate Event") as validate_span:
                    validate_span.set_attribute("app.component", "click_event")
                    event = ClickEvent.model_validate(event_data)
            except ValidationError as exc:
                mark_span_error(span, exc)
                span.set_attribute("messaging.process.result", "invalid")
                await consumer.send_to_dlq(raw_message, str(exc))
                with tracer.start_as_current_span("Kafka Consumer Commit"):
                    await consumer.consumer.commit()
                return

            await insert_click_event(clickhouse_client, event)
            span.set_attribute("messaging.process.result", "processed")
            logger.info("Click event stored in ClickHouse")
            with tracer.start_as_current_span("Kafka Consumer Commit"):
                await consumer.consumer.commit()
        except Exception as exc:
            mark_span_error(span, exc)
            raise



async def run_consumer():

    tracer_provider = configure_tracing()
    consumer = ClickEventConsumer()
    clickhouse_client = None

    try:

        clickhouse_client = await create_clickhouse_client()

        await consumer.start()

        logger.info("Waiting for click events...")

        async for message in consumer.consumer:

            await process_message(

                consumer,

                message,

                clickhouse_client,

            )

    finally:
        try:
            await consumer.stop()
        finally:
            try:
                if clickhouse_client is not None:
                    await clickhouse_client.close()
            finally:
                shutdown_tracing(tracer_provider)


if __name__ == "__main__":

    try:

        asyncio.run(run_consumer())

    except KeyboardInterrupt:

        logger.info("Consumer interrupted by user")
