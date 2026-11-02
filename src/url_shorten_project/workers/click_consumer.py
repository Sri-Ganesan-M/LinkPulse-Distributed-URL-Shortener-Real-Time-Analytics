import asyncio
import json
import logging

from aiokafka.errors import KafkaError
from pydantic import ValidationError

from url_shorten_project.infrastructure.kafka.consumer import ClickEventConsumer
from url_shorten_project.infrastructure.database.session import AsyncSessionLocal

from url_shorten_project.repositories.click_event_repository import save_click_event

from url_shorten_project.schemas.click_event import ClickEvent


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)


async def process_message(
    consumer: ClickEventConsumer,
    message
):

    raw_message = message.value

    # 1. Validate the incoming event
    try:

        event_data = json.loads(
            raw_message.decode("utf-8")
        )

        event = ClickEvent.model_validate(event_data)

    except (json.JSONDecodeError, ValidationError, UnicodeDecodeError) as exc:

        await consumer.send_to_dlq(
            raw_message,
            str(exc)
        )

        # Commit only after the DLQ publish succeeds.
        await consumer.consumer.commit()

        return

    # 2. Store the validated event
    async with AsyncSessionLocal() as db:

        try:

            inserted = await save_click_event(
                db=db,
                event=event
            )

            if inserted:

                logger.info(
                    "Processed click event: %s | %s",
                    event.event_id,
                    event.short_code
                )

            else:

                logger.info(
                    "Duplicate event ignored: %s",
                    event.event_id
                )

        except Exception:

            await db.rollback()

            logger.exception(
                "Database processing failed"
            )

            # Do not commit the Kafka offset.
            # Kafka can redeliver this message.
            raise

    # 3. Commit Kafka offset only after database processing
    await consumer.consumer.commit()


async def run_consumer():

    consumer = ClickEventConsumer()

    try:

        await consumer.start()

        logger.info("Waiting for click events...")

        async for message in consumer.consumer:

            try:

                await process_message(
                    consumer,
                    message
                )

            except Exception:

                logger.exception(
                    "Failed to process Kafka message"
                )

                # Stop the worker rather than silently advancing
                # past a message that wasn't persisted.
                raise

    finally:

        await consumer.stop()


if __name__ == "__main__":

    try:

        asyncio.run(run_consumer())

    except KeyboardInterrupt:

        logger.info("Consumer interrupted by user")