# NiFi для чтения топиков из Kafka-кластера Yandex Cloud

## Что в папке

| Файл | Назначение |
|---|---|
| `docker-compose.yml` | Запуск NiFi 1.28 (одиночный узел, HTTP UI на 8080) |
| `make-truststore.sh` | Конвертация корневого сертификата Yandex Cloud в JKS-трастстор |
| `README.md` | Инструкция по запуску и настройке процессора |

## Шаг 1. Подготовить сертификат

NiFi подключается к Kafka через Java-клиент, которому нужен JKS-трастстор
(PEM-файл напрямую Java-клиент Kafka не принимает).

1. Положи корневой сертификат Yandex в папку `certs/`:

   ```bash
   mkdir -p certs
   cp /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt certs/
   ```

   Если файл лежит в другом месте — поправь путь в команде выше.

2. Сделай скрипт исполняемым и запусти:

   ```bash
   chmod +x make-truststore.sh
   ./make-truststore.sh
   ```

   Скрипт поднимет контейнер с JDK, выполнит `keytool` и создаст
   `certs/truststore.jks` (пароль хранилища по умолчанию — `nifitrust`,
   можно переопределить переменной `STORE_PASS`).

## Шаг 2. Запустить NiFi

```bash
docker compose up -d
```

UI будет доступен на http://localhost:8080/nifi


## Шаг 3. Настроить процессор ConsumeKafka

В UI NiFi создай процессор **ConsumeKafka_2_0** (Kafka 3.x) и заполни свойства:

| Свойство | Значение |
|---|---|
| Kafka Brokers | `rc1a-....mdb.yandexcloud.net:9091,rc1b-....:9091,rc1e-....:9091` (все 3 брокера через запятую) |
| Security Protocol | `SASL_SSL` |
| SASL Mechanism | `SCRAM-SHA-512` |
| Username / Password | твой пользователь/пароль от Kafka |
| SSL Truststore | `/opt/nifi/certs/truststore.jks` |
| SSL Truststore Password | `nifitrust` (или свой из `STORE_PASS`) |
| SSL Truststore Type | `JKS` |
| Topic Name(s) | `test_topic` |
| Group ID | `nifi-consumer-group` |
| Message Demarcator | `
` |

Путь `/opt/nifi/certs/...` — это то, как монтируется папка `./certs` внутри
контейнера (см. `volumes` в docker-compose.yml). Для процессоров PublishKafka
и для подсоединения к Schema Registry трастстор указывается так же.

## Шаг 4. Проверка

1. Запусти `producer.py` из основного проекта — он отправит 10 сообщений в `test_topic`.
2. В NiFi подключи после ConsumeKafka процессор **LogAttribute** (свойство
   `Log Payload: true`) и запусти оба процессора.

Шаблон проекта сохранен в эту папку yp_7.xml