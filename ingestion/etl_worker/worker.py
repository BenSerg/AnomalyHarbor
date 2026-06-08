import asyncio
import json
import logging
import time

import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from prometheus_client import start_http_server
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from ingestion.common.config import config
from ingestion.common.metrics import check_duration, message_errors, message_success
from ingestion.db.uow import UnitOfWork

logger = logging.getLogger(__name__)


async def process_message(message: AbstractIncomingMessage):
    async with message.process():
        start = time.monotonic()
        try:
            body = message.body.decode()
            data = json.loads(body)
            logger.debug("Декодированное сообщение: %s", data)
            async with UnitOfWork() as uow:
                await uow.telemetry.add(data)
            message_success.inc()
            check_duration.observe(time.monotonic() - start)
            logger.info("Сообщение успешно сохранено в БД")
        except json.JSONDecodeError as e:
            logger.error(
                "Ошибка декодирования JSON: %s. Тело сообщения: %s", e, message.body
            )
            message_errors.inc()
            check_duration.observe(time.monotonic() - start)
        except Exception as e:
            logger.error("Ошибка при сохранении в БД: %s", e)
            message_errors.inc()
            check_duration.observe(time.monotonic() - start)


class RabbitMQConsumer:
    def __init__(self):
        self.connection = None
        self.channel = None
        self.queue = None
        self.exchange = None
        self._stop_working = False
        self._processing = False
        self._iterator = None

    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, max=100, min=2),
        retry=retry_if_exception_type(aio_pika.exceptions.AMQPConnectionError),
        reraise=True,
    )
    async def connect(self):
        await self.cleanup_resources()

        logger.info("Попытка подключения к RabbitMQ...")
        self.connection = await aio_pika.connect_robust(config.RABBITMQ_URL)
        logger.info("Подключение к RabbitMQ установлено")
        self.channel = await self.connection.channel()

        await self.channel.set_qos(prefetch_count=10)

        self.queue = await self.channel.declare_queue(config.QUEUE_NAME, durable=True)
        logger.info("Очередь %s объявлена", config.QUEUE_NAME)

        self.exchange = await self.channel.declare_exchange(
            config.EXCHANGE_NAME, durable=True, type=aio_pika.ExchangeType.TOPIC
        )
        logger.info("Exchange %s объявлен", config.EXCHANGE_NAME)

        await self.queue.bind(self.exchange, routing_key="sensor.*")
        logger.info(
            "Очередь %s привязана к exchange %s с ключом 'sensor.*'",
            config.QUEUE_NAME,
            config.EXCHANGE_NAME,
        )

    async def stop(self):

        logger.info("Остановка consumer...")
        self._stop_working = True
        if self._iterator:
            await self._iterator.close()
        while self._processing:
            await asyncio.sleep(0.1)

        if self.connection:
            await self.connection.close()
            logger.info("Соединение с RabbitMQ закрыто")

    async def consume(self):
        try:
            if not self.queue:
                raise RuntimeError("Очередь consumer не создана")

            logger.info("Начало прослушивания очереди %s", config.QUEUE_NAME)
            self._processing = True
            self._iterator = self.queue.iterator()
            async for message in self._iterator:
                if self._stop_working:
                    logger.info("Получен сигнал остановки, выход из цикла обработки")
                    break
                logger.debug(
                    "Получено сообщение с delivery_tag=%s", message.delivery_tag
                )
                await process_message(message)
        except asyncio.CancelledError as e:
            logger.info("Получен сигнал о завершении %s", e)
        finally:
            self._processing = False
            logger.info("Цикл обработки сообщений завершён")

    async def cleanup_resources(self):
        try:
            if self.connection:
                await self.connection.close()
                logger.debug("Старое соединение закрыто при очистке")
            if self._iterator:
                await self._iterator.close()
        except Exception as e:
            logger.error("Ошибка при очистке ресурсов: %s", e)
        finally:
            self.connection = None
            self.channel = None
            self.queue = None
            self.exchange = None


async def main():
    logging.basicConfig(level=logging.INFO)
    logger.info("Запуск consumer...")
    consumer = RabbitMQConsumer()
    start_http_server(config.METRICS_PORT)
    await consumer.connect()
    try:
        await consumer.consume()
    except Exception as e:
        logger.error("Consumer завершён с ошибкой: %s", e)
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
