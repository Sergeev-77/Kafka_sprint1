from confluent_kafka import Producer, KafkaError, Message
from message import Message, MessageSerializer
import json
import time
import logging

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SingleProducer:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self.conf = {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "producer",
            "acks": "all",  # подтверждение от всех реплик
            "retries": 5,  # количество повторных попыток
            "max.in.flight.requests.per.connection": 1,  # cохраняет порядок сообщений
            "enable.idempotence": True,  # гарантия отсутствия дублирования
            "request.timeout.ms": 30000,  # время ожидания удачной отправки
            "message.timeout.ms": 60000,  # время отправки на все попытки
            "linger.ms": 5,  # время между сообщ. для упаковки в батч
        }
        self.producer = Producer(self.conf)
        self.topic = topic

    def delivery_callback(self, err: KafkaError, msg: Message) -> None:
        """Callback для подтверждения доставки"""
        if err:
            logger.error(f"Ошибка доставки: {err}")
        else:
            logger.info(
                f"Сообщение доставлено в топик: {msg.topic()} "
                f"ключ: {msg.key().decode()} "
                f"партиция: {msg.partition()} оффсет: {msg.offset()}"
            )

    def produce_message(self, message: str, key: str) -> None:
        """Отправка сообщения в Kafka"""
        try:
            message = Message(**{"message": message, "timestamp": time.time()})
            message_serialized = MessageSerializer()(message)
            # отправка
            self.producer.produce(
                topic=self.topic,
                key=key,
                value=message_serialized,
                callback=self.delivery_callback,
            )

            # обработка событий (неблокирующая) с колбэком
            self.producer.poll(0)

        except Exception as e:
            logger.error(f"Ошибка отправки сообщения: {e}")
            raise

    def flush(self):
        """Ожидание отправки всех сообщений"""
        self.producer.flush()


if __name__ == "__main__":
    producer = SingleProducer(
        bootstrap_servers="localhost:19092,localhost:19093,localhost:19094",
        topic="practice2",
    )

    # отправка сообщений
    for i in range(100):
        message_text = f"Cообщение {i}"
        producer.produce_message(message=message_text, key=str(i))
        time.sleep(0.3)  # задержка между сообщениями

    # ожидаем отправки всех сообщений
    producer.flush()
    logger.info("Все сообщения отправлены")
