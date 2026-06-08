import json
import logging

import aio_pika
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from ingestion.common.config import config


class RabbitMQPublisher:
    def __init__(self):
        self.connection = None
        self.channel = None
        self.exchange = None

    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, max=100, min=2),
        retry=retry_if_exception_type(aio_pika.exceptions.AMQPConnectionError),
        reraise=True,
    )
    async def connect(self):
        await self.cleanup_resources()
        self.connection = await aio_pika.connect_robust(config.RABBITMQ_URL)
        self.channel = await self.connection.channel()
        self.exchange = await self.channel.get_exchange(
            config.EXCHANGE_NAME, ensure=True
        )

    async def publish(self, sensor_id: str, message: dict):
        if self.exchange:
            await self.exchange.publish(
                message=aio_pika.Message(
                    body=json.dumps(message).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=config.build_routing_key(sensor_id),
            )
        else:
            raise RuntimeError("Exchange не существует")

    async def close(self):
        await self.cleanup_resources()

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        try:
            await self.close()
        except Exception as e:
            logging.error(e)

    async def cleanup_resources(self):
        try:
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
        except Exception as e:
            logging.error(f"Ошибка в ходе закрытия соединения publisher: {e}")
        finally:
            self.connection = None
            self.channel = None
            self.exchange = None
