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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)


async def process_message(consumer, message, clickhouse_client):

    raw_message = message.value

    try:

        event_data = json.loads(raw_message.decode("utf-8"))

        event = ClickEvent.model_validate(event_data)

    except (json.JSONDecodeError, ValidationError, UnicodeDecodeError) as exc:

        await consumer.send_to_dlq(raw_message, str(exc))

        await consumer.consumer.commit()

        return

    await insert_click_event(clickhouse_client, event)

    logger.info(

        "Click event stored in ClickHouse: %s | %s",

        event.event_id,

        event.short_code,

    )

    await consumer.consumer.commit()



async def run_consumer():

    consumer = ClickEventConsumer()

    clickhouse_client = await create_clickhouse_client()

    try:

        await consumer.start()

        logger.info("Waiting for click events...")

        async for message in consumer.consumer:

            await process_message(

                consumer,

                message,

                clickhouse_client,

            )

    finally:

        await consumer.stop()

        await clickhouse_client.close()


if __name__ == "__main__":

    try:

        asyncio.run(run_consumer())

    except KeyboardInterrupt:

        logger.info("Consumer interrupted by user")