#!/bin/sh
set -eu
: "${WM_REGISTRY_KEYSTORE_PASSWORD:?WM_REGISTRY_KEYSTORE_PASSWORD obligatorio}"
: "${WM_REGISTRY_ENROLL_KEY:?WM_REGISTRY_ENROLL_KEY obligatorio}"
: "${WM_REGISTRY_INTERNAL_KEY:?WM_REGISTRY_INTERNAL_KEY obligatorio}"
WM_REGISTRY_KEYSTORE=${WM_REGISTRY_KEYSTORE:-/tls/registry.p12}
WM_REGISTRY_CERT_SANS=${WM_REGISTRY_CERT_SANS:-dns:localhost,dns:registry,ip:127.0.0.1}
mkdir -p "$(dirname "$WM_REGISTRY_KEYSTORE")" /data /certs
if [ ! -f "$WM_REGISTRY_KEYSTORE" ]; then
  keytool -genkeypair -alias registry -keyalg RSA -keysize 3072 -validity 365 \
    -storetype PKCS12 -keystore "$WM_REGISTRY_KEYSTORE" \
    -storepass "$WM_REGISTRY_KEYSTORE_PASSWORD" -keypass "$WM_REGISTRY_KEYSTORE_PASSWORD" \
    -dname "CN=WaterManagement Registry, OU=SD, O=UA, C=ES" \
    -ext "SAN=$WM_REGISTRY_CERT_SANS" -noprompt
fi
keytool -exportcert -alias registry -keystore "$WM_REGISTRY_KEYSTORE" \
  -storepass "$WM_REGISTRY_KEYSTORE_PASSWORD" -rfc -file /certs/registry.crt >/dev/null
exec java -cp /app/classes es.ua.sd.registry.RegistryServer
