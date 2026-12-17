#!/usr/bin/env bash
set -Eeuo pipefail

# WaterManagement Release 2 — despliegue EC2 con IPv4 pública cambiante.
# Ejecutar en EC2 desde la raíz del proyecto: bash deploy-aws-ip.sh
# Compatible con la configuración validada en EC2 el 17/12/2026.
# No elimina volúmenes ni la base de datos. Conserva los secretos de .env.

cd "$(dirname "$(realpath "$0")")"
for f in compose.yaml .env; do
  [[ -f "$f" ]] || { echo "ERROR: falta $f en $(pwd)" >&2; exit 1; }
done
command -v curl >/dev/null || { echo 'ERROR: falta curl'; exit 1; }
command -v python3 >/dev/null || { echo 'ERROR: falta python3'; exit 1; }

DC=(sudo docker compose -f compose.yaml -f compose.aws-ports.yml)
# Se puede pasar IP como argumento. Sin argumento, detectar desde la propia EC2.
IP="${1:-$(curl -4fsS --connect-timeout 4 --max-time 8 https://checkip.amazonaws.com | tr -d '\r\n')}"
python3 - "$IP" <<'PY'
import ipaddress,sys
try: ip=ipaddress.ip_address(sys.argv[1]); assert ip.version==4 and ip.is_global
except Exception: sys.exit('ERROR: IPv4 pública inválida: '+sys.argv[1])
PY
printf 'IP pública de EC2: %s\n' "$IP"

# Secrets: leer las variables, SIN imprimirlos, y pasar solo la clave necesaria a keytool.
CENTRAL_PASS="$(python3 - <<'PY'
from pathlib import Path
v={}
for l in Path('.env').read_text().splitlines():
    if l and not l.lstrip().startswith('#') and '=' in l:
        k,x=l.split('=',1); v[k.strip()]=x.strip().strip('"').strip("'")
print(v.get('WM_CENTRAL_KEYSTORE_PASSWORD',''))
PY
)"
[[ ${#CENTRAL_PASS} -ge 6 ]] || { echo 'ERROR: WM_CENTRAL_KEYSTORE_PASSWORD no encontrada en .env'; exit 1; }
[[ -f tls/central.p12 && -f tls/central.crt ]] || { echo 'ERROR: faltan tls/central.p12 y/o tls/central.crt. No se realizará una rotación destructiva.'; exit 1; }

# Override no destructivo: sustituye listener externo de Kafka y publica Registry.
cat > compose.aws-ports.yml <<EOF
services:
  broker:
    environment:
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://broker:29092,PLAINTEXT_HOST://${IP}:9092
  registry:
    ports:
      - "8443:8443"
    environment:
      WM_REGISTRY_CERT_SANS: dns:registry,dns:localhost,ip:127.0.0.1,ip:${IP}
EOF
"${DC[@]}" config --quiet

# La IP ha cambiado solo si falta en el SAN de los certificados actuales.
central_info="$(sudo docker run --rm -v "$(pwd)/tls:/tls:ro" eclipse-temurin:17-jdk keytool -printcert -file /tls/central.crt 2>/dev/null)"
reg_info="$(sudo docker run --rm -v watermanagement_registry_certs:/certs:ro eclipse-temurin:17-jdk keytool -printcert -file /certs/registry.crt 2>/dev/null)"
# keytool muestra en diversas versiones 'IPAddress: 1.2.3.4' o 'IP Address: ...'.
if ! printf '%s\n' "$central_info" | grep -Eq "IP(Address| Address): *${IP//./\\.}([^0-9.]|$)"; then
  echo 'Certificado Central: la nueva IP no está en SAN. Se renovará únicamente el certificado/keystore.'
  "${DC[@]}" stop central
  mkdir -p tls/backup
  sudo cp -a tls/central.p12 tls/central.crt tls/backup/
  sudo docker run --rm -v "$(pwd)/tls:/tls" -e PASS="$CENTRAL_PASS" -e PUBLIC_IP="$IP" eclipse-temurin:17-jdk bash -ec '
    rm -f /tls/central-new.p12 /tls/central-new.crt
    keytool -genkeypair -alias central -keyalg RSA -keysize 3072 -validity 365 \
      -storetype PKCS12 -keystore /tls/central-new.p12 -storepass "$PASS" -keypass "$PASS" \
      -dname "CN=central" -ext "SAN=dns:central,dns:localhost,ip:127.0.0.1,ip:$PUBLIC_IP" -noprompt
    keytool -exportcert -alias central -keystore /tls/central-new.p12 -storepass "$PASS" \
      -rfc -file /tls/central-new.crt
    mv -f /tls/central-new.p12 /tls/central.p12
    mv -f /tls/central-new.crt /tls/central.crt
  '
else
  echo 'Certificado Central: SAN correcto; se conserva.'
fi

if ! printf '%s\n' "$reg_info" | grep -Eq "IP(Address| Address): *${IP//./\\.}([^0-9.]|$)"; then
  echo 'Certificado Registry: la nueva IP no está en SAN. Se renovará el keystore TLS, NO los datos de Registry.'
  "${DC[@]}" stop registry central
  mkdir -p tls/backup
  sudo docker run --rm -v watermanagement_registry_tls:/tls -v "$(pwd)/tls/backup:/backup" alpine sh -ec '
    if [ -f /tls/registry.p12 ]; then cp /tls/registry.p12 /backup/registry.p12.bak; fi
    rm -f /tls/registry.p12
  '
  # El entrypoint de Registry regenera su keystore utilizando WM_REGISTRY_CERT_SANS.
  "${DC[@]}" up -d --no-deps --force-recreate registry
  # El certificado público del volumen se actualizará al iniciar Registry.
else
  echo 'Certificado Registry: SAN correcto; se conserva.'
fi

# Garantizar Registry activo antes de servicios dependientes.
"${DC[@]}" up -d --no-deps registry
for i in $(seq 1 30); do
  if "${DC[@]}" exec -T registry keytool -printcert -file /certs/registry.crt >/dev/null 2>&1; then break; fi
  sleep 2
done
# Copiar copia pública al proyecto; copiar volumen no modifica el secreto ni keystore.
tmpcert="$(mktemp tls/registry-live.XXXXXX)"
openssl s_client -connect 127.0.0.1:8443 -servername registry </dev/null 2>/dev/null | openssl x509 -out "$tmpcert"
openssl x509 -in "$tmpcert" -noout -checkip "$IP"
mv -f "$tmpcert" tls/registry.crt
sudo docker cp tls/registry.crt watermanagement-registry-1:/certs/registry.crt

# Se recrea broker para que anuncie la nueva IP. Persistencia Kafka intacta.
"${DC[@]}" up -d --no-deps --force-recreate broker
"${DC[@]}" up -d registry broker kafka-init central api-central

echo '--- Estado AWS ---'
"${DC[@]}" ps
echo "IP AWS configurada: $IP"
echo "Certificados públicos: $(pwd)/tls/central.crt y $(pwd)/tls/registry.crt"
echo 'ATENCIÓN: distribuir los nuevos .crt a PC2 si han cambiado; actualizar .env de PC1/PC2.'
echo 'ATENCIÓN: este script no modifica las reglas de seguridad AWS ni abre API Central para Weather.'
