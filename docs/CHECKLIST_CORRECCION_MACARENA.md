# Evidencias y límites de validación — Release 2 Macarena

## Qué se ejecutó en este entorno

Se compilaron con `javac --release 17` las fuentes completas de `WM_Registry`, `WM_W` y `WM_WS_M` (incluyendo `RegistryClient`).

Se ejecutó `python tests/test_release2_macarena.py` con JDK 21 en compatibilidad Java 17 y Python 3; resultado **9 tests superados**:

1. Registry HTTPS: credencial de alta obligatoria, alta 201, alta duplicada 409, token aleatorio, token no almacenado en claro, verificación interna 200, acceso no autorizado 401.
2. Reinicio de Registry: se mantiene el registro y token válido en disco.
3. Renovación: invalidación del token antiguo, aceptación del nuevo.
4. Baja: denegación sin token, baja autorizada y rechazo posterior de autenticación.
5. Token con TTL de 1 segundo: expira, se rechaza y permite reemisión autorizada.
6. Weather: consulta simulada, lluvia, recuperación, helada y cambio de ciudades en caliente sin reiniciar.
7. Fallo de OpenWeather: error controlado y posterior recuperación.
8. API_Central inaccesible: reintento de notificación hasta éxito.
9. Monitor real: alta previa HTTPS, persistencia de credencial, reconocimiento de la WS por Registry y reutilización tras reinicio; el socket de CENTRAL se simuló con una respuesta TCP de Release 1.

Las dos APIs remotas se simularon para pruebas deterministas. **Esto NO demuestra la integración del sistema completo ni la fiabilidad de OpenWeather real.**

## Parte de la guía de corrección: estado actual

| Requisito | Estado | Pendiente |
|---|---|---|
| Estructura `WM_Registry` y `WM_W` | IMPLEMENTADO | Comprobar deployment Cloud/Lab |
| API REST de alta y baja con HTTPS | IMPLEMENTADO y probado localmente | Desplegar certificado válido para nombre real |
| Tokens caducables y validación | IMPLEMENTADO (verificación interna de token + expiración) | Central debe usar verificación y sincronizar bajas |
| Llamadas a OpenWeather cada 4 s | IMPLEMENTADO y probado contra mock | Validar API key real y comportamiento con proveedor |
| Cambio de ciudad de WS sin reinicio | IMPLEMENTADO y probado | Demostración con estación real/Front |
| Avisos a API_Central y reintentos | IMPLEMENTADO y probado contra mock | Que exista API_Central y aplicar alertas en CENTRAL/Engine |
| Riego termina normalmente con mal clima | PENDIENTE DE INTEGRACIÓN | CENTRAL y Engine deben respetar la excepción de clima |
| Registry cae sin detener WS autenticadas | PARCIAL | Central debe conservar autenticaciones activas |
| Autenticación segura WS↔CENTRAL | PENDIENTE DE INTEGRACIÓN | Otro módulo; el TCP de Release 1 sigue sin autenticación |
| AES simétrico por estación en mensajes | PENDIENTE DE INTEGRACIÓN | Otro módulo; Kafka sigue con texto en claro |
| Front/Dashboard | PENDIENTE DE INTEGRACIÓN | Otro módulo |
| Docker build/up real y Cloud + dos PC | NO PROBADO EN ESTE ENTORNO | Ejecutar en PC con Docker/AWS; requisito obligatorio |

## Requisitos para darlo por completo ante el profesor

- Compilar imágenes y hacer `docker compose ... up` en la infraestructura real.
- API_Central debe recibir `POST /api/weather/alerts` y reflejar alertas en DB/Front y en la lógica de riego.
- CENTRAL debe validar el token entregado por Registry usando TLS y un canal seguro; revocación y clave simétrica por WS.
- Probar baja real de estación, clave errónea, token caducado, fallo de TLS y reconexión.
- Probar lluvia con WS REGANDO durante 20-30 s: el riego termina NORMAL y luego pasa a FUERA_SERVICIO; después volver a disponible al mejorar.
- Capturar evidencias reales, registrar prompts en el repositorio y documentar arranque en dos PC + Cloud.

**No presentar como probado lo marcado PENDIENTE o NO PROBADO: la guía penaliza o no puntúa requisitos que el profesor no puede verificar en el despliegue integrado.**
