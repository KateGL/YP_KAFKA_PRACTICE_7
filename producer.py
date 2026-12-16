import json
import time
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField

# --- Настройки ---
BROKERS = "rc1d-0kurul421gfbkjv9.mdb.yandexcloud.net:9091"
USER = "producer_1"
PASSWORD = "producer_1"
CA_CERT = "/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt"
TOPIC = "test_topic"
SR_URL = "https://rc1d-0kurul421gfbkjv9.mdb.yandexcloud.net:443"

kafka_conf = {
    "bootstrap.servers": BROKERS,
    "security.protocol": "SASL_SSL",
    "ssl.ca.location": CA_CERT,
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": USER,
    "sasl.password": PASSWORD,
}

sr_conf = {
    "url": SR_URL,
    # Schema Registry Yandex принимает те же креденшелы, что и кластер
    "basic.auth.user.info": f"{USER}:{PASSWORD}",
    "ssl.ca.location": CA_CERT,
}

schema = {
    "type": "record",
    "name": "TestSchema",
    "fields": [
        {"name": "name", "type": "string"},
        {"name": "comment", "type": "string"},
    ],
}

sr_client = SchemaRegistryClient(sr_conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Ошибка доставки: {err}")
    else:
        print(f"Доставлено: {msg.topic()} [{msg.partition()}] offset={msg.offset()}")

producer = Producer(kafka_conf)

value_serializer = AvroSerializer(
    sr_client,
    schema_str=json.dumps(schema),  # вот так: json.dumps вместо str
)

key_serializer = StringSerializer("utf_8")

for i in range(10):
    message = {
        "name": f"user_{i}",
        "comment": f"тестовое сообщение №{i}",
    }
    producer.produce(
        topic=TOPIC,
        key=key_serializer(f"key_{i}"),
        value=value_serializer(
            message,
            SerializationContext(TOPIC, MessageField.VALUE),
        ),
        on_delivery=delivery_report,
    )
    producer.poll(0)
    print(f"Отправлено: {message}")
    time.sleep(0.5)

producer.flush()
print("✅ Все сообщения отправлены")

