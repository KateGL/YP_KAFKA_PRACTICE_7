#!/usr/bin/env bash
# Создаёт JKS-трастстор из корневого сертификата Yandex Cloud,
# который затем подключается к NiFi-процессорам Kafka.
#
# Использование:
#   ./make-truststore.sh [путь_к_YandexInternalRootCA.crt]
set -euo pipefail

CA_FILE="${1:-certs/YandexInternalRootCA.crt}"
OUT="certs/truststore.jks"
STORE_PASS="${STORE_PASS:-nifitrust}"

mkdir -p certs

if [ ! -f "$CA_FILE" ]; then
  echo "❌ Не найден файл сертификата: $CA_FILE"
  echo "   Скачай YandexInternalRootCA.crt и положи в папку certs/"
  exit 1
fi

docker run --rm -v "$(pwd)":/work -w /work eclipse-temurin:17-jre \
  keytool -importcert \
    -alias yandex-ca \
    -file "$CA_FILE" \
    -keystore "$OUT" \
    -storepass "$STORE_PASS" \
    -storetype JKS \
    -noprompt

echo "✅ Готово: $OUT (пароль хранилища: $STORE_PASS)"
