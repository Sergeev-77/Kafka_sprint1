from confluent_kafka import Consumer
import json
import logging
import time
from message import MessageDeserializer

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BatchMessageConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        batch_size: int = 10,
    ):
        self.conf = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            # самое раннее сообщ если не сохранен оффсет
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        self.consumer = Consumer(self.conf)
        self.topic = topic
        self.batch_size = batch_size  # Минимум 10 сообщений в пачке
        self.processed_batches = 0

    def process_messages(self, messages: list) -> None:
        """Обработка одного сообщения"""
        for msg in messages:
            try:
                data = MessageDeserializer()(msg.value())
                logger.info(
                    f"SingleConsumer: Получено сообщение - {data.message} "
                    f"ключ: {msg.key().decode()} "
                    f"партиция: {msg.partition()} оффсет: {msg.offset()}"
                )

                # Имитация обработки
                time.sleep(0.5)

            except Exception as e:
                logger.error(f"Ошибка обработки сообщения: {e}")

    def start_consuming(self) -> None:
        """Запуск потребления сообщений"""
        self.consumer.subscribe([self.topic])
        logger.info("BatchMessageConsumer запущен. Ожидание сообщений...")
        messages = []
        try:
            while True:
                logger.info(f"Сбор батча: {len(messages)} из {self.batch_size}")
                msg = self.consumer.poll(1)
                if msg is None:
                    logger.info("Ожидание сообщения...")
                    continue
                if msg.error():
                    logger.error(f"Ошибка получентия сообщения: {msg.error()}")
                    continue
                messages.append(msg)
                if len(messages) >= self.batch_size:
                    logger.info(f"Собран батч в {len(messages)} сообщений")
                    logger.info(f"Начальный офсет: {messages[0].offset()}")
                    logger.info(f"Конечный офсет: {messages[-1].offset()}")
                    self.process_messages(messages)
                    logger.info(f"Батч обработан")
                    logger.info(f"Коммит офсета батча")
                    self.consumer.commit(
                        message=messages[-1], asynchronous=False
                    )
                    messages = []

        except KeyboardInterrupt:
            logger.info("Остановка потребителя...")
        finally:
            self.consumer.close()


if __name__ == "__main__":
    consumer = BatchMessageConsumer(
        bootstrap_servers="localhost:19092,localhost:19093,localhost:19094",
        topic="practice2",
        group_id="batch-consumer-group",
    )
    consumer.start_consuming()
