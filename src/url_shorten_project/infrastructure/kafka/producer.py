import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from url_shorten_project.core.config import get_settings
from url_shorten_project.schemas.click_event import ClickEvent


logger = logging.getLogger(__name__)

settings = get_settings()


class ClickEventPublisher:

    def __init__(self):

        self.producer: AIOKafkaProducer | None = None

        self.queue: asyncio.Queue = asyncio.Queue(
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

        await asyncio.wait_for(
            producer.start(),
            timeout=5
        )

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

        try:

            self.queue.put_nowait(
                event.model_dump_json()
            )

            return True

        except asyncio.QueueFull:

            logger.warning(
                "Click event queue full. Dropping event."
            )

            return False

    async def _process_events(self):

        while True:

            event = await self.queue.get()

            try:

                if self.producer is None:

                    try:
                        await self.connect()

                    except Exception:

                        logger.exception(
                            "Unable to reconnect to Kafka. "
                            "Dropping click event."
                        )

                        await asyncio.sleep(1)
                        continue

                await self.producer.send_and_wait(
                    self.topic,
                    event
                )

                logger.debug(
                    "Click event published"
                )

            except KafkaError:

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