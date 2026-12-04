import json
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from opentelemetry.trace import SpanKind

from url_shorten_project.core.config import get_settings
from url_shorten_project.core.tracing import get_tracer, inject_trace_context
from url_shorten_project.core.tracing import mark_span_error


logger = logging.getLogger(__name__)

settings = get_settings()


class ClickEventConsumer:

    def __init__(self):

        self.consumer = AIOKafkaConsumer(
            settings.KAFKA_CLICK_TOPIC,

            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,

            group_id=settings.KAFKA_CONSUMER_GROUP,

            auto_offset_reset=settings.KAFKA_CONSUMER_AUTO_OFFSET_RESET,

            enable_auto_commit=False
        )

        self.dlq_producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
        )

        self.running = False

    async def start(self):
        with get_tracer().start_as_current_span("Kafka Consumer Connect") as span:
            span.set_attribute("app.component", "kafka")
            span.set_attribute("messaging.destination", settings.KAFKA_CLICK_TOPIC)
            try:
                await self.consumer.start()
                await self.dlq_producer.start()
            except Exception as exc:
                mark_span_error(span, exc)
                raise

        self.running = True

        logger.info(
            "Kafka consumer started: %s",
            settings.KAFKA_CLICK_TOPIC
        )

    async def stop(self):

        self.running = False

        await self.consumer.stop()

        await self.dlq_producer.stop()

        logger.info("Kafka consumer stopped")

    async def send_to_dlq(self, raw_message: bytes, reason: str):

        payload = {
            "original_message": raw_message.decode(
                "utf-8",
                errors="replace"
            ),
            "error": reason
        }

        with get_tracer().start_as_current_span(
            "Kafka DLQ Publish", kind=SpanKind.PRODUCER
        ) as span:
            span.set_attribute("app.component", "kafka")
            span.set_attribute("messaging.destination", settings.KAFKA_DLQ_TOPIC)
            headers = [
                (key, value.encode("ascii"))
                for key, value in inject_trace_context().items()
            ]
            try:
                await self.dlq_producer.send_and_wait(
                    settings.KAFKA_DLQ_TOPIC,
                    json.dumps(payload).encode("utf-8"),
                    headers=headers,
                )
            except Exception as exc:
                mark_span_error(span, exc)
                raise

        logger.warning(
            "Invalid event sent to DLQ: %s",
            reason
        )
