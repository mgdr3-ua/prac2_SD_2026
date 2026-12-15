
## Registry: enrolamiento, validación y baja HTTPS

- **Monitor → Registry:** `POST https://<registry>:8443/api/stations`, header `X-Enrollment-Key`, JSON `{"id":"WS-01","location":"Alicante"}`. HTTP 201 devuelve token individual y `expiresAt`; la clave nunca se imprime.
- **CENTRAL → Registry (contrato acordado):** `POST https://<registry>:8443/api/autenticaciones/verificar`, header `Authorization: Bearer <WM_REGISTRY_INTERNAL_KEY>`, JSON `{"estacion":"WS-01","credencial":"<token individual>"}`. HTTP 200: `{"autorizado":true,"ubicacion":"Alicante"}`. Rechazo 401 o estado de error. El secreto de servicio no es el token WS.
- **Endpoint legado adicional (para pruebas):** `POST /api/stations/{id}/verify`, header `X-Internal-Key` y Bearer de la WS.
- **Baja:** `DELETE /api/stations/{id}` con token WS válido o clave administrativa.
- **Renovación:** `POST /api/stations/{id}/renew` con Bearer vigente o clave administrativa. La credencial anterior queda inválida.
- **Seguridad:** HTTPS con comprobación del certificado y nombre DNS. No se admiten tokens en registros de auditoría.

## Monitor ↔ CENTRAL (TLS)

- Puerto `6000`, socket TLS con certificado verificable; `DataInputStream.readUTF()` / `DataOutputStream.writeUTF()`.
- Autenticación inicial: `AUTENTICAR|WS-01|<CREDENCIAL_WS>`.
- Respuesta válida: `AUTORIZADO|WS-01|2|<CLAVE_AES256_BASE64>` (número de versión variable).
- Rechazo: `DENEGADO|...`. No aceptar una WS sin registro válido.
- Tras autenticar, Monitor instala la clave para Engine en un volumen privado; Engine confirma la versión por heartbeat.
- Estado/avería/respuestas entre WS y CENTRAL se cifran `ENC2`.
- Revocación desde menú CENTRAL: versión actual invalidada, bloqueo de seguridad y reautenticación desde menú de Monitor.

## Kafka: cifrado de comunicación WS ↔ CENTRAL

- `ordenes-estaciones`: CENTRAL publica tramas cifradas con clave Kafka = ID estación.
- `eventos-estaciones`: Engine publica tramas cifradas con clave Kafka = ID estación.
- Forma `ENC2|<WS-ID>|<VERSION>|<NONCE_B64>|<CIPHERTEXT_Y_TAG_B64>`.
- Algoritmo AES-256-GCM, nonce aleatorio de 12 bytes, autenticación de 128 bits, AAD exacto **`<WS-ID>|<VERSION>`**. El cifrado autentica identidad y versión, y ambos extremos rechazan versiones inválidas y mensajes repetidos.
- Texto cifrado V2: `accion=INICIAR;solicitud=...;estacion=...;operario=...;duracion_segundos=...` con URL-encoding UTF-8. El protocolo anterior con `#` solo se utiliza después de descifrar, internamente.
- `solicitudes-riego` y `notificaciones-operarios` de WM_FO conservan su formato sin cifrado nuevo (según especificación).

## Weather → API_Central (código real de Mónica)

- `PUT http(s)://<API_CENTRAL>/api/estaciones/WS-01/alerta-clima`.
- Header: `Authorization: Bearer <WM_WEATHER_API_TOKEN>`.
- JSON:

```json
{"ciudad":"Madrid,ES","temperatura":-2.5,"lluvia":false,"alerta":true,"motivo":"HELADA"}
```

- `WM_W` consulta OpenWeather **cada 4 segundos**, vuelve a enviar el estado para reconciliar reinicios y cambia ciudades en caliente por menú o endpoint `PUT /api/weather/stations/{id}` con `X-WM-Admin-Key`.
- API_Central Node reenvía a `http://central:8091/api/alertas` (servicio interno de CENTRAL) y devuelve HTTP 202 si registra la alerta. CENTRAL aplica un bloqueo meteorológico diferido: **no interrumpe el riego en curso**.
- Si deja de llover, se elimina **solo** el bloqueo meteorológico. Los bloqueos de administrador, seguridad y fuga permanecen.
- Error externo: conservar último estado comunicado, mostrar fallo, reintentar sin declarar "clima favorable" por ausencia de datos.

## Despliegue

- Local: `compose.yaml` con API_Central Node y su Front embebido (ruta protegida mediante Basic Auth).
- Cloud: `compose.cloud.yml` con broker, Registry, CENTRAL, API_Central y SQLite (volumen).
- Laboratorio PC1: `compose.lab-pc1.yml` con WM_W y operarios.
- Laboratorio PC2: `compose.lab-pc2.yml` con dos estaciones, o `compose.lab-ws-instance.yml` para añadir instancias independientes.
- Los certificados públicos de Registry y CENTRAL deben copiarse a `certs/` del PC2; las **claves privadas nunca** deben copiarse allí. El nombre o IP del certificado debe coincidir con la URL usada.
- Las conexiones remotas y el panel web deben protegerse con reglas de firewall; se recomienda HTTPS mediante proxy inverso para API_Central pública.
