from confluent_kafka import Consumer
import json
import logging
import time
from message import MessageDeserializer

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SingleMessageConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
    ):
        self.conf = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            # самое раннее сообщ елси не сохранен оффсет
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,  # Автоматический коммит оффсета
            "auto.commit.interval.ms": 1000,
        }
        self.consumer = Consumer(self.conf)
        self.topic = topic

    def process_message(self, msg) -> None:
        """Обработка одного сообщения"""
        try:
            # data = json.loads(msg.value().decode("utf-8"))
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
        logger.info("SingleMessageConsumer запущен. Ожидание сообщений...")

        try:
            while True:
                # Poll с таймаутом 1 секунда
                msg = self.consumer.poll(1.0)
                if msg is None:
                    logger.info("Ожидание сообщения...")
                    continue
                if msg.error():
                    logger.error(f"Ошибка потребителя: {msg.error()}")
                    continue

                # Обработка одного сообщения
                self.process_message(msg)

        except KeyboardInterrupt:
            logger.info("Остановка потребителя...")
        finally:
            self.consumer.close()


if __name__ == "__main__":
    consumer = SingleMessageConsumer(
        bootstrap_servers="localhost:19092,localhost:19093,localhost:19094",
        topic="practice2",
        group_id="single-consumer-group",
    )
    consumer.start_consuming()
