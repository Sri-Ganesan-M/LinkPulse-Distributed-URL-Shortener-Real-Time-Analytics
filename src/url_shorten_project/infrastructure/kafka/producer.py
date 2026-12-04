import asyncio
import logging
from dataclasses import dataclass

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from opentelemetry.trace import SpanKind

from url_shorten_project.core.config import get_settings
from url_shorten_project.schemas.click_event import ClickEvent
from url_shorten_project.core.metrics import KAFKA_EVENTS
from url_shorten_project.core.tracing import (
    extract_trace_context,
    get_tracer,
    inject_trace_context,
    mark_span_error,
)

logger = logging.getLogger(__name__)

settings = get_settings()


@dataclass(slots=True)
class QueuedClickEvent:
    payload: str
    trace_context: dict[str, str]


class ClickEventPublisher:

    def __init__(self):

        self.producer: AIOKafkaProducer | None = None

        self.queue: asyncio.Queue[QueuedClickEvent] = asyncio.Queue(
            maxsize=settings.KAFKA_QUEUE_SIZE
        )

        self.worker_task: asyncio.Task | None = None

        self.topic = settings.KAFKA_CLICK_TOPIC

    async def connect(self):

        producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            client_id=settings.KAFKA_CLIENT_ID,
            value_serializer=lambda value: value.encode("utf-8")
        )

        with get_tracer().start_as_current_span("Kafka Connect") as span:
            span.set_attribute("app.component", "kafka")
            span.set_attribute("messaging.destination", self.topic)
            try:
                await asyncio.wait_for(producer.start(), timeout=5)
            except Exception as exc:
                mark_span_error(span, exc)
                raise

        self.producer = producer

        logger.info("Connected to Kafka")

    async def start(self):

        try:
            await self.connect()

        except Exception:
            logger.exception(
                "Kafka unavailable during startup"
            )

        self.worker_task = asyncio.create_task(
            self._process_events()
        )

    def enqueue(self, short_code: str) -> bool:

        event = ClickEvent(
            short_code=short_code
        )

        with get_tracer().start_as_current_span("Kafka Event Enqueue") as span:
            span.set_attribute("app.component", "kafka")
            span.set_attribute("messaging.destination", self.topic)
            try:
                self.queue.put_nowait(
                    QueuedClickEvent(event.model_dump_json(), inject_trace_context())
                )
                span.set_attribute("messaging.enqueue.result", "queued")
                return True
            except asyncio.QueueFull as exc:
                span.set_attribute("messaging.enqueue.result", "dropped")
                mark_span_error(span, exc)
                KAFKA_EVENTS.labels(result="dropped").inc()
                logger.warning("Click event queue full. Dropping event.")
                return False

    async def _process_events(self):

        while True:

            queued_event = await self.queue.get()

            try:

                if self.producer is None:

                    try:
                        await self.connect()

                    except Exception:
                        KAFKA_EVENTS.labels(

                            result="dropped"

                        ).inc()

                        logger.exception(
                            "Unable to reconnect to Kafka. "
                            "Dropping click event."
                        )

                        await asyncio.sleep(1)
                        continue

                parent_context = extract_trace_context(queued_event.trace_context)
                tracer = get_tracer()
                with tracer.start_as_current_span(
                    "Kafka Publish", context=parent_context, kind=SpanKind.PRODUCER
                ) as span:
                    span.set_attribute("app.component", "kafka")
                    span.set_attribute("messaging.destination", self.topic)
                    headers = [
                        (key, value.encode("ascii"))
                        for key, value in inject_trace_context().items()
                    ]
                    try:
                        await self.producer.send_and_wait(
                            self.topic,
                            queued_event.payload,
                            headers=headers,
                        )
                        span.set_attribute("messaging.publish.result", "published")
                    except Exception as exc:
                        mark_span_error(span, exc)
                        raise
                KAFKA_EVENTS.labels(

                    result="published"

                ).inc()

                logger.debug(
                    "Click event published"
                )

            except KafkaError:

                KAFKA_EVENTS.labels(

                    result="failed"

                ).inc()

                logger.exception(
                    "Failed to publish click event"
                )

                if self.producer is not None:

                    try:
                        await self.producer.stop()

                    except Exception:
                        logger.exception(
                            "Failed to close Kafka producer"
                        )

                    self.producer = None

            except Exception:

                KAFKA_EVENTS.labels(

                    result="failed"

                ).inc()

                logger.exception(
                    "Unexpected click event publishing error"
                )

            finally:

                self.queue.task_done()

    async def stop(self):

        if self.worker_task is not None:

            self.worker_task.cancel()

            try:
                await self.worker_task

            except asyncio.CancelledError:
                pass

        if self.producer is not None:

            await self.producer.stop()

            self.producer = None

        logger.info("Kafka publisher stopped")


click_event_publisher = ClickEventPublisher()
