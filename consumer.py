from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

BROKERS = "rc1a-lhsds1herdcsvu8s.mdb.yandexcloud.net:9091"
USER = "consumer_1"
PASSWORD = "consumer_1"
CA_CERT = "/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt"
TOPIC = "test_topic"
SR_URL = "https://rc1a-lhsds1herdcsvu8s.mdb.yandexcloud.net:443"

kafka_conf = {
    "bootstrap.servers": BROKERS,
    "security.protocol": "SASL_SSL",
    "ssl.ca.location": CA_CERT,
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": USER,
    "sasl.password": PASSWORD,
    "group.id": "test-consumer-group-2",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
}

sr_conf = {
    "url": SR_URL,
    "basic.auth.user.info": f"{USER}:{PASSWORD}",
    "ssl.ca.location": CA_CERT,
}

sr_client = SchemaRegistryClient(sr_conf)
deserializer = AvroDeserializer(sr_client)

consumer = Consumer(kafka_conf)
consumer.subscribe([TOPIC])

print("Консьюмер запущен, жду сообщения... (Ctrl+C для выхода)")
try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Ошибка: {msg.error()}")
            continue
        value = deserializer(
            msg.value(),
            SerializationContext(msg.topic(), MessageField.VALUE),
        )
        print(f"Получено: key={msg.key().decode()}, value={value}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    print("Консьюмер остановлен")
