import json
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from url_shorten_project.core.config import get_settings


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

        await self.consumer.start()

        await self.dlq_producer.start()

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

        await self.dlq_producer.send_and_wait(
            settings.KAFKA_DLQ_TOPIC,
            json.dumps(payload).encode("utf-8")
        )

        logger.warning(
            "Invalid event sent to DLQ: %s",
            reason
        )