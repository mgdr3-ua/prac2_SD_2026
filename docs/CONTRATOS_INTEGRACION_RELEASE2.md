# Contratos para fusionar `release2-macarena` con el trabajo de API_Central y Seguridad

## A. Registry -> Central -> Monitor

- Alta: `POST https://<registry>:8443/api/stations`, cuerpo `{"id":"WS-01","location":"Alicante"}`, cabecera `X-Enrollment-Key: <secret>`. Respuesta HTTP 201: `{"id":...,"location":...,"token":...,"expiresAt":...}`.
- Verificación desde Central: `POST https://<registry>:8443/api/stations/WS-01/verify`, con `Authorization: Bearer <token>` y `X-Internal-Key: <secret-inter-servicios>`. HTTP 200: `{"valid":true,"id":"WS-01","location":"Alicante","expiresAt":"..."}`. HTTP 401: rechazo.
- Baja: `DELETE https://<registry>:8443/api/stations/WS-01`, Bearer de la WS o `X-Admin-Key`. Borra registro e invalida el token inmediatamente.
- Renovación: `POST https://<registry>:8443/api/stations/WS-01/renew` con Bearer válido o clave administrativa: devuelve token nuevo, inválida el anterior.
- `RegistryClient.java` ya permite registrar el Monitor y guardar el token sin mostrarlo. **Pendiente del módulo de Seguridad:** sustituir el registro directo por autenticación Central↔Monitor por canal seguro, verificar el token y devolver la clave simétrica por WS; no enviar el token por TCP heredado en claro. No registrar en CENTRAL a una WS no autenticada.
- Si Registry cae, no se pueden completar altas/verificaciones nuevas, pero las WS previamente autenticadas deben seguir operando según el diseño de CENTRAL.
- Sincronización de bajas: CENTRAL debe invalidar sus sesiones/claves para WS que Registry dé de baja (p. ej. consulta de estado, aviso firmado, eventos o revalidación periódica). La baja en Registry, por sí sola, no desconecta un Engine ya autorizado.

## B. WM_W -> API_Central (contrato ya implementado por WM_W)

**Petición:** `POST ${WM_WEATHER_CENTRAL_URL}` (por defecto `http://central:8081/api/weather/alerts` en Docker de desarrollo), cabeceras `Content-Type: application/json`, `X-WM-Weather-Key: <secret>`. Ejemplo:

```json
{
  "stationId": "WS-01",
  "city": "Madrid,ES",
  "alert": true,
  "temperatureC": -2.5,
  "condition": "Snow",
  "reason": "HELADA",
  "timestamp": "2026-12-04T10:00:00Z"
}
```

- `alert=true`: clima adverso por `HELADA` o `PRECIPITACION`. CENTRAL debe impedir **nuevos** riegos de esa estación. Si el Engine ya riega, **permitir que concluya normalmente** y entonces pasar a `FUERA_SERVICIO`. El Engine de Release 1 ejecuta `BLOQUEAR` con parada inmediata: **NO enviárselo de forma inmediata durante un riego**, porque incumple el enunciado.
- `alert=false`: clima favorable. Borrar **solo** el bloqueo meteorológico, sin anular averías, desconexiones o bloqueos administrativos. Restaurar únicamente si las otras condiciones lo permiten.
- Estados simultáneos: conservar por separado `bloqueada_administrativamente`, `alerta_climatica`, `fuga`, `conexion_engine` y `regando` (se recomienda columnas distintas, no sobrescribir un único campo `estado` sin precedencia).
- El endpoint debe aceptar mensajes repetidos de forma idempotente y devolver HTTP 2xx tras aplicar/almacenar el cambio. Para que WM_W reintente cuando CENTRAL no esté disponible, responder 5xx o conexión fallida cuando no se acepte el aviso.
- Los cambios se notifican al Front/Dashboard y los eventos operacionales se auditan. Aconsejable mostrar ciudad, temperatura, motivo, hora del último dato y estado del servicio meteorológico.
- Restringir el endpoint con clave interna fuerte. Si se usa Cloud, asegurar con HTTPS/red privada. Configurar `WM_WEATHER_CENTRAL_URL` según IP/nombre real: `central` solo resuelve dentro de la red Compose del mismo host.

**Respuesta positiva mínima recomendada**: `{"accepted":true,"stationId":"WS-01"}` (el contenido no lo interpreta WM_W, solo verifica HTTP 2xx).

## C. Gestión de fallos que se evaluará

1. Registry apagado: WS ya autenticada sigue; nuevo registro falla con error controlado; al volver Registry, se recuperan altas/validaciones.
2. API_Central apagada: WM_W consulta OpenWeather, registra error, reintenta cada ciclo hasta que el endpoint acepte la alerta; el riego anterior no se interrumpe por el Front/API.
3. OpenWeather caído: WM_W no se cierra ni convierte desconocido en clima bueno; registra error y vuelve a consultar a los 4 segundos.
4. WS cambiada de ciudad en caliente desde menú o `PUT /api/weather/stations/{id}`: se consulta nueva ciudad inmediatamente y se envía el estado resultante.
5. Revocación/caducidad de tokens: Registry responde 401; Central rechaza autenticación; no permitir el fallback inseguro una vez activado el modo de seguridad.
6. Kafka caído: corresponde a la otra parte; el Registry REST y el sondeo de Weather no dependen de Kafka directamente.

## D. Endpoints administrativos de WM_W

- `GET http://<host>:8082/health`: estado del proceso.
- `GET http://<host>:8082/api/weather/stations`: mapa WS -> ciudad.
- `GET http://<host>:8082/api/weather/status`: temperatura, condición, alerta, fecha y error.
- `PUT http://<host>:8082/api/weather/stations/WS-01`, body `{"city":"Oslo,NO"}` y cabecera `X-WM-Admin-Key`: cambia ciudad sin reiniciar.
- `DELETE .../WS-01` con clave administrativa: deja de consultar esa estación. Requiere acordar con CENTRAL cómo limpiar alertas anteriores si se elimina la estación de supervisión.

Los secretos no deben entrar en Git; las claves y certificados se almacenan en volúmenes o gestores de secretos.
