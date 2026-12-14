
const express = require("express");
const { consultar } = require("./db");
const { timingSafeEqual } = require("node:crypto");
const { registrarPanel } = require("./panel");

// Creamos la aplicacion que atendera las peticiones REST.
const app = express();

// Utilizamos el puerto indicado en las variables de entorno.
// Si no se indica ninguno, utilizamos el 8080.
const puerto = Number(process.env.PORT || 8080);

// Evitamos mostrar informacion innecesaria sobre el servidor.
app.disable("x-powered-by");

// Permitimos recibir peticiones con datos en formato JSON.
app.use(express.json({ limit: "16kb" }));

// Registramos las rutas del Front web
registrarPanel(app);

const tokenMeteorologico = process.env.WM_WEATHER_API_TOKEN || "";


const tokenPanel = process.env.API_PANEL_TOKEN || "";

// Comprobamos la credencial utilizada por los servicios internos
// para consultar informacion de monitorizacion.
function autorizarPanel(req, res, next) {

    if (!tokenPanel) {
        return res.status(503).json({
            error: "Acceso al panel sin configurar"
        });
    }

    const autorizacion = req.get("Authorization") || "";

    if (!autorizacion.startsWith("Bearer ")) {
        return res.status(401).json({
            error: "No autorizado"
        });
    }

    const recibido = Buffer.from(autorizacion.slice(7));
    const esperado = Buffer.from(tokenPanel);

    if (recibido.length !== esperado.length || !timingSafeEqual(recibido, esperado)) {

        return res.status(401).json({
            error: "No autorizado"
        });
    }

    next();
}

const urlCentral = process.env.CENTRAL_ALERT_URL ||
    "http://central:8091/api/alertas";

// Comprobamos la credencial utilizada por WM_W.
function tokenValido(authorization) {

    if (!tokenMeteorologico || !authorization?.startsWith("Bearer ")) {
        return false;
    }

    const recibido = Buffer.from(authorization.slice(7));
    const esperado = Buffer.from(tokenMeteorologico);

    return recibido.length === esperado.length &&
        timingSafeEqual(recibido, esperado);
}

// Comprobamos que la informacion meteorologica sea coherente.
function validarAlerta(datos) {

    if (!datos || typeof datos !== "object" || Array.isArray(datos)) {
        return false;
    }

    const { ciudad, temperatura, lluvia, alerta, motivo } = datos;

    if (typeof ciudad !== "string" ||
        ciudad.trim().length === 0 ||
        ciudad.length > 100) {
        return false;
    }

    if (typeof temperatura !== "number" ||
        !Number.isFinite(temperatura)) {
        return false;
    }

    if (typeof lluvia !== "boolean" ||
        typeof alerta !== "boolean") {
        return false;
    }

    if (motivo !== undefined &&
        (typeof motivo !== "string" || motivo.length > 300)) {
        return false;
    }

    // Hay alerta si llueve o la temperatura es inferior a 0 grados.
    const condicionesAdversas = lluvia || temperatura < 0;

    return alerta === condicionesAdversas;
}

// Endpoint para comprobar que API_Central funciona correctamente.
app.get("/api/health", (req, res) => {

    res.status(200).json({
        servicio: "API_Central",
        estado: "OK"
    });

});

// Consultamos las estaciones registradas y su estado.
app.get("/api/estaciones", (req, res) => {

    try {
        const estaciones = consultar(`
            SELECT id, ubicacion, estado, bloqueada
            FROM estaciones
            ORDER BY id
        `);

        res.status(200).json(estaciones);

    } catch (error) {
        console.error("Error al consultar estaciones:", error.message);

        res.status(503).json({
            error: "No se pueden consultar las estaciones"
        });
    }

});

// Consultamos los operarios registrados en Central.
app.get("/api/operarios", (req, res) => {

    try {
        const operarios = consultar(`
            SELECT id
            FROM operarios
            ORDER BY id
        `);

        res.status(200).json(operarios);

    } catch (error) {
        console.error("Error al consultar operarios:", error.message);

        res.status(503).json({
            error: "No se pueden consultar los operarios"
        });
    }

});

// Consultamos los riegos que estan actualmente registrados.
app.get("/api/riegos", (req, res) => {

    try {
        const riegos = consultar(`
            SELECT estacion, operario, caudal, volumen, segundos
            FROM riegos_actuales
            ORDER BY estacion
        `);

        res.status(200).json(riegos);

    } catch (error) {
        console.error("Error al consultar riegos:", error.message);

        res.status(503).json({
            error: "No se pueden consultar los riegos"
        });
    }

});


// Recibimos las alertas meteorologicas de WM_W.
app.put("/api/estaciones/:id/alerta-clima", async (req, res) => {

    // La comunicacion requiere una credencial compartida.
    if (!tokenMeteorologico) {
        return res.status(503).json({
            error: "Servicio meteorologico sin configurar"
        });
    }

    if (!tokenValido(req.headers.authorization)) {
        return res.status(401).json({
            error: "No autorizado"
        });
    }

    const estacion = req.params.id;

    // Comprobamos el identificador de la estacion.
    if (!/^[A-Za-z0-9_-]{1,48}$/.test(estacion)) {
        return res.status(400).json({
            error: "Identificador de estacion invalido"
        });
    }

    // Comprobamos los datos recibidos.
    if (!validarAlerta(req.body)) {
        return res.status(400).json({
            error: "Datos meteorologicos invalidos"
        });
    }

    try {
        // Reenviamos la alerta al componente Java de Central.
        const respuesta = await fetch(urlCentral, {
            method: "PUT",
            headers: {
                "Content-Type": "application/json",
                "Authorization": `Bearer ${tokenMeteorologico}`
            },
            body: JSON.stringify({
                ciudad: req.body.ciudad,
                temperatura: req.body.temperatura,
                lluvia: req.body.lluvia,
                alerta: req.body.alerta,
                motivo: req.body.motivo || "",
                estacion: estacion
            }),
            signal: AbortSignal.timeout(3000)
        });

        const contenido = await respuesta.text();

        // No confirmamos una alerta si Central la ha rechazado.
        if (!respuesta.ok) {
            console.error(
                "Central rechazo la alerta. HTTP:",
                respuesta.status
            );

            return res.status(502).json({
                error: "Central no ha aceptado la alerta"
            });
        }

        // La confirmacion solo se devuelve tras recibir respuesta de Central.
        return res.status(200).json({
            estacion,
            resultado: "REGISTRADA_PENDIENTE"
        });

    } catch (error) {
        console.error(
            "No se pudo comunicar la alerta a Central:",
            error.message
        );

        return res.status(502).json({
            error: "No se pudo comunicar con Central"
        });
    }
});


/*
 * Adaptamos las alertas enviadas por WM_W al formato
 * meteorologico que ya utiliza nuestra Central.
 */
app.post("/api/weather/alerts", async (req, res) => {

    // Utilizamos la misma credencial que ya protege
    // el endpoint meteorologico de API_Central.
    if (!tokenMeteorologico) {
        return res.status(503).json({
            error: "Servicio meteorologico sin configurar"
        });
    }

    const claveRecibida = req.get("X-WM-Weather-Key");

    if (!claveRecibida || !tokenValido("Bearer " + claveRecibida)) {

        return res.status(401).json({
            error: "No autorizado"
        });
    }

    const datos = req.body;

    if (!datos || typeof datos !== "object" || Array.isArray(datos)) {

        return res.status(400).json({
            error: "Datos meteorologicos invalidos"
        });
    }

    const {
        stationId,
        city,
        temperatureC,
        alert,
        condition,
        reason,
        timestamp
    } = datos;

    // Comprobamos los campos que envia WeatherOffice.
    if (typeof stationId !== "string" ||
        !/^[A-Za-z0-9_-]{1,48}$/.test(stationId) ||
        typeof city !== "string" ||
        city.trim().length === 0 ||
        city.length > 100 ||
        typeof temperatureC !== "number" ||
        !Number.isFinite(temperatureC) ||
        typeof alert !== "boolean" ||
        typeof condition !== "string" ||
        condition.length > 100 ||
        !["HELADA", "PRECIPITACION", "NORMAL"].includes(reason) ||
        typeof timestamp !== "string" ||
        !Number.isFinite(Date.parse(timestamp))) {

        return res.status(400).json({
            error: "Datos meteorologicos invalidos"
        });
    }

    // Comprobamos la coherencia entre motivo y alerta.
    const motivoEsperado = temperatureC < 0
        ? "HELADA"
        : alert ? "PRECIPITACION" : "NORMAL";

    if (reason !== motivoEsperado) {
        return res.status(400).json({
            error: "Motivo meteorologico incoherente"
        });
    }

    // El motivo PRECIPITACION indica condiciones de lluvia o nieve.
    // Si hay helada, la temperatura ya justifica la alerta.
    const lluvia = reason === "PRECIPITACION";

    // Traducimos los campos al contrato que entiende WM_Central.
    const alertaCentral = {
        estacion: stationId,
        ciudad: city,
        temperatura: temperatureC,
        lluvia: lluvia,
        alerta: alert,
        motivo: reason
    };

    try {
        const respuesta = await fetch(urlCentral, {
            method: "PUT",
            headers: {
                "Content-Type": "application/json",
                "Authorization": `Bearer ${tokenMeteorologico}`
            },
            body: JSON.stringify(alertaCentral),
            signal: AbortSignal.timeout(3000)
        });

        if (!respuesta.ok) {
            console.error("Central rechazo la alerta de WM_W:", respuesta.status);

            return res.status(502).json({
                error: "Central no ha aceptado la alerta"
            });
        }

        // HTTP 202: Central ha registrado el cambio.
        // La aplicacion sobre Engine puede ser posterior.
        return res.status(202).json({
            accepted: true,
            stationId: stationId,
            resultado: "REGISTRADA_PENDIENTE"
        });

    } catch (error) {
        console.error("No se pudo reenviar la alerta de WM_W:", error.message);

        return res.status(502).json({
            error: "No se pudo comunicar con Central"
        });
    }
});


// Consultamos las alertas meteorologicas registradas en Central.
app.get("/api/alertas", autorizarPanel, (req, res) => {

    try {
        const alertas = consultar(`
            SELECT
                estacion,
                ciudad,
                temperatura,
                lluvia,
                alerta,
                motivo,
                pendiente,
                actualizado_utc
            FROM clima_ws
            ORDER BY estacion
        `);

        res.status(200).json(alertas);

    } catch (error) {
        console.error("Error al consultar alertas:", error.message);

        res.status(503).json({
            error: "No se pueden consultar las alertas"
        });
    }
});

// Consultamos los ultimos acontecimientos de auditoria.
app.get("/api/auditoria", autorizarPanel, (req, res) => {

    try {
        const eventos = consultar(`
            SELECT
                id,
                fecha_hora_utc,
                actor,
                ip_origen,
                accion,
                resultado,
                descripcion
            FROM auditoria
            ORDER BY id DESC
            LIMIT 50
        `);

        res.status(200).json(eventos);

    } catch (error) {
        console.error("Error al consultar auditoria:", error.message);

        res.status(503).json({
            error: "No se puede consultar la auditoria"
        });
    }
});

// Mostramos el estado de las claves sin recuperar su contenido.
app.get("/api/seguridad/claves", autorizarPanel, (req, res) => {

    try {
        const estados = consultar(`
            SELECT
                e.id AS estacion,
                CASE
                    WHEN c.estacion IS NULL THEN 'SIN_CLAVE'
                    WHEN c.revocada = 1 THEN 'REVOCADA'
                    ELSE 'VIGENTE'
                END AS estado_clave,
                c.version AS version,
                COALESCE(b.bloqueada, 0) AS bloqueo_seguridad
            FROM estaciones e
            LEFT JOIN claves_ws c
                ON c.estacion = e.id
            LEFT JOIN bloqueos_seguridad b
                ON b.estacion = e.id
            ORDER BY e.id
        `);

        res.status(200).json(estados);

    } catch (error) {
        console.error("Error al consultar estado de claves:", error.message);

        res.status(503).json({
            error: "No se puede consultar el estado de las claves"
        });
    }
});

// Si el cliente solicita una ruta que no existe, devolvemos un error.
app.use((req, res) => {

    res.status(404).json({
        error: "Ruta no encontrada"
    });

});

// Iniciamos el servidor REST para atender las peticiones HTTP.
app.listen(puerto, "0.0.0.0", () => {

    console.log("API_Central iniciada en el puerto " + puerto);

});