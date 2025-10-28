from confluent_kafka.serialization import Serializer, Deserializer


class Message:
    def __init__(self, message: str, timestamp: float):
        self.message = message
        self.timestamp = int(timestamp)


class MessageSerializer(Serializer):
    def __call__(self, obj: Message, ctx=None):
        mess_bytes = obj.message.encode("utf-8")
        mess_size = len(mess_bytes)

        result = mess_size.to_bytes(4, byteorder="big")
        result += mess_bytes
        result += obj.timestamp.to_bytes(4, byteorder="big")
        return result


class MessageDeserializer(Deserializer):
    def __call__(self, value: bytes, ctx=None):
        if value is None:
            return None

        mess_size = int.from_bytes(value[0:4], byteorder="big")
        mess_bytes = value[4 : 4 + mess_size]
        message = mess_bytes.decode("utf-8")

        ts_bytes = value[4 + mess_size : 8 + mess_size]
        ts_value = int.from_bytes(ts_bytes, byteorder="big")

        return Message(message, ts_value)
