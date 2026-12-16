import json
import requests
from requests.auth import HTTPBasicAuth

BROKER_FQDN = "rc1a-lhsds1herdcsvu8s.mdb.yandexcloud.net"
SR_USER = "kafka_admin"
SR_PASS = "kafka_admin"
CA_CERT = "/usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt"
TOPIC_NAME = "test_topic"

# Имя subject: обычно <топик>-value
subject_name = f"{TOPIC_NAME}-value"

schema_definition = {
    "type": "record",
    "name": "TestSchema",
    "fields": [
        {"name": "name", "type": "string"},
        {"name": "comment", "type": "string"}
    ]
}

url = f"https://{BROKER_FQDN}:443/subjects/{subject_name}/versions"
payload = {"schema": json.dumps(schema_definition)}

print(f"Отправляем схему для subject: {subject_name} на {BROKER_FQDN}")

resp = requests.post(
    url,
    json=payload,
    auth=HTTPBasicAuth(SR_USER, SR_PASS),
    verify=CA_CERT,
    headers={"Content-Type": "application/vnd.schemaregistry.v1+json"}
)

print("Status:", resp.status_code)
print("Response:", resp.json())

if resp.ok:
    schema_id = resp.json().get("id")
    print(f"✅ Схема зарегистрирована. schema_id = {schema_id}")
else:
    print("❌ Ошибка регистрации схемы")