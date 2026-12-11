
"use strict";

const { DatabaseSync } = require("node:sqlite");
const { createHash, timingSafeEqual } = require("node:crypto");

function registrarPanel(app) {

    const usuario = process.env.PANEL_USER || "";
    const contrasena = process.env.PANEL_PASSWORD || "";
    const dbPath = process.env.DB_PATH || "/data/wm_central.db";

    function comparar(a, b) {
        const hashA = createHash("sha256").update(a).digest();
        const hashB = createHash("sha256").update(b).digest();
        return timingSafeEqual(hashA, hashB);
    }

    function autorizar(req, res, next) {
        if (!usuario || !contrasena) {
            return res.status(503).send("El acceso al panel no esta configurado.");
        }

        const cabecera = req.get("Authorization") || "";

        if (!cabecera.startsWith("Basic ")) {
            res.set("WWW-Authenticate", 'Basic realm="WM Central"');
            return res.status(401).send("Autenticacion requerida");
        }

        let credenciales;

        try {
            credenciales = Buffer.from(cabecera.slice(6), "base64").toString("utf8");
        } catch {
            return res.status(401).send("Credenciales invalidas");
        }

        const separador = credenciales.indexOf(":");
        const nombre = credenciales.slice(0, separador);
        const clave = credenciales.slice(separador + 1);

        if (separador < 0 ||
            !comparar(nombre, usuario) ||
            !comparar(clave, contrasena)) {

            res.set("WWW-Authenticate", 'Basic realm="WM Central"');
            return res.status(401).send("Acceso denegado");
        }

        next();
    }

    function escapar(valor) {
        return String(valor ?? "")
            .replaceAll("&", "&amp;")
            .replaceAll("<", "&lt;")
            .replaceAll(">", "&gt;")
            .replaceAll('"', "&quot;")
            .replaceAll("'", "&#39;");
    }

    function estadoVisual(estado) {
        const e = String(estado || "").toUpperCase();

        if (e === "DISPONIBLE") return "disponible";
        if (e === "REGANDO") return "regando";
        if (e.includes("FUGA")) return "fuga";
        if (e === "FUERA_SERVICIO") return "fuera";
        return "desconectada";
    }

    app.get("/panel", autorizar, (req, res) => {
        let db;

        try {
            db = new DatabaseSync(dbPath, {
                readOnly: true,
                timeout: 5000
            });

            const estaciones = db.prepare(`
                SELECT
                    e.id,
                    e.ubicacion,
                    e.estado,
                    e.bloqueada,
                    c.temperatura,
                    c.lluvia,
                    c.alerta,
                    c.motivo,
                    CASE
                        WHEN k.estacion IS NULL THEN 'SIN_CLAVE'
                        WHEN k.revocada = 1 THEN 'REVOCADA'
                        ELSE 'VIGENTE'
                    END AS estado_clave,
                    COALESCE(s.bloqueada, 0) AS bloqueo_seguridad
                FROM estaciones e
                LEFT JOIN clima_ws c
                    ON c.estacion = e.id
                LEFT JOIN claves_ws k
                    ON k.estacion = e.id
                LEFT JOIN bloqueos_seguridad s
                    ON s.estacion = e.id
                ORDER BY e.id
            `).all();

            
            // Recuperamos los ultimos 20 eventos de auditoria.
            // Solo consultamos los campos necesarios para el panel.
            const eventosAuditoria = db.prepare(`
                SELECT
                    id,
                    fecha_hora_utc,
                    actor,
                    accion,
                    resultado,
                    descripcion
                FROM auditoria
                ORDER BY id DESC
                LIMIT 20
            `).all();

            // Escapamos los datos antes de introducirlos en HTML.
            const filasAuditoria = eventosAuditoria.map(evento => `
                <tr>
                    <td>${escapar(evento.fecha_hora_utc)}</td>
                    <td>${escapar(evento.actor)}</td>
                    <td>${escapar(evento.accion)}</td>
                    <td>${escapar(evento.resultado)}</td>
                    <td>${escapar(evento.descripcion)}</td>
                </tr>
            `).join("");

            // Consultamos los operarios registrados.
            const operarios = db.prepare(`
                SELECT id
                FROM operarios
                ORDER BY id
            `).all();

            // Consultamos los riegos que estan en curso.
            const riegosActivos = db.prepare(`
                SELECT estacion, operario, caudal, volumen, segundos
                FROM riegos_actuales
                ORDER BY estacion
            `).all();

            // Construimos las filas de la tabla de operarios.
            const filasOperarios = operarios.map(op => `
                <tr>
                    <td>${escapar(op.id)}</td>
                    <td>Registrado</td>
                </tr>
            `).join("");

            // Construimos las filas de los riegos activos.
            const filasRiegos = riegosActivos.map(riego => `
                <tr>
                    <td>${escapar(riego.estacion)}</td>
                    <td>${escapar(riego.operario)}</td>
                    <td>${escapar(riego.caudal)} L/min</td>
                    <td>${escapar(riego.volumen)} L</td>
                    <td>${escapar(riego.segundos)} s</td>
                </tr>
            `).join("");


            // Consultamos los ultimos 20 riegos finalizados.
            const historialRiegos = db.prepare(`
                SELECT
                    solicitud,
                    estacion,
                    operario,
                    motivo,
                    duracion_segundos,
                    volumen_litros,
                    fecha_fin_utc
                FROM historial_riegos
                ORDER BY fecha_fin_utc DESC, solicitud DESC
                LIMIT 20
            `).all();

            const filasHistorialRiegos = historialRiegos.map(riego => `
                <tr>
                    <td>${escapar(riego.fecha_fin_utc)}</td>
                    <td>${escapar(riego.solicitud)}</td>
                    <td>${escapar(riego.estacion)}</td>
                    <td>${escapar(riego.operario)}</td>
                    <td>${escapar(riego.motivo)}</td>
                    <td>${escapar(riego.duracion_segundos)} s</td>
                    <td>${escapar(riego.volumen_litros)} L</td>
                </tr>
            `).join("");

            const total = estaciones.length;
            const disponibles = estaciones.filter(e => e.estado === "DISPONIBLE").length;
            const regando = estaciones.filter(e => e.estado === "REGANDO").length;
            const alertas = estaciones.filter(e => Number(e.alerta) === 1).length;

            const tarjetas = estaciones.map(e => {
                const clase = estadoVisual(e.estado);

                return `
                    <article class="estacion ${clase}">
                        <div class="cabecera">
                            <h2>${escapar(e.id)}</h2>
                            <span class="estado">
                                ${escapar(e.estado)}
                            </span>
                        </div>

                        <p class="ubicacion">
                            ${escapar(e.ubicacion)}
                        </p>

                        <div class="datos">
                            <div>
                                <small>Temperatura</small>
                                <strong>${e.temperatura == null
                                    ? "Sin datos"
                                    : escapar(e.temperatura) + " °C"}
                                </strong>
                            </div>

                            <div>
                                <small>Lluvia</small>
                                <strong>${e.lluvia == null
                                    ? "Sin datos"
                                    : escapar(e.lluvia)}
                                </strong>
                            </div>

                            <div>
                                <small>Clave AES</small>
                                <strong>${escapar(e.estado_clave)}</strong>
                            </div>

                            <div>
                                <small>Bloqueo de seguridad</small>
                                <strong>
                                    ${Number(e.bloqueo_seguridad)
                                        ? "Activo" : "No"}
                                </strong>
                            </div>
                        </div>

                        ${Number(e.alerta) === 1 ? `
                            <p class="alerta">
                                Alerta meteorológica:
                                ${escapar(e.motivo || "Sin motivo")}
                            </p>
                        ` : ""}

                        ${Number(e.bloqueada) === 1 ? `
                            <p class="aviso">
                                Bloqueo administrativo activo
                            </p>
                        ` : ""}
                    </article>
                `;
            }).join("");

            res.set("Cache-Control", "no-store");
            res.type("html").send(`<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="5">
<title>Water Management | Central</title>
<style>
    * { box-sizing: border-box; }
    body {
        margin: 0;
        background: #f3f6fa;
        color: #172235;
        font-family: system-ui, sans-serif;
    }
    header {
        background: #10243d;
        color: white;
        padding: 26px max(24px, 5vw);
    }
    header h1 { margin: 0; font-size: 26px; }
    header p { color: #c9d5e5; margin-bottom: 0; }
    main {
        max-width: 1250px;
        margin: 28px auto;
        padding: 0 20px;
    }
    .resumen {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
        gap: 14px;
        margin-bottom: 28px;
    }
    .indicador, .estacion {
        background: white;
        border-radius: 12px;
        padding: 20px;
        box-shadow: 0 3px 15px #10243d12;
    }
    .indicador small, .datos small {
        display: block;
        color: #5b6779;
        margin-bottom: 6px;
    }
    .indicador strong { font-size: 30px; }
    .estaciones {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
        gap: 18px;
    }
    .estacion { border-top: 6px solid #87909e; }
    .disponible { border-color: #178657; }
    .regando {
        border-color: #178657;
        animation: pulso 1.5s infinite;
    }
    .fuga { border-color: #ca3636; background: #fff0f0; }
    .fuera { border-color: #e48c23; background: #fff7eb; }
    .desconectada { border-color: #87909e; background: #f0f1f3; }
    .cabecera {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 8px;
    }
    .cabecera h2 { margin: 0; }
    .estado {
        font-size: 12px;
        font-weight: bold;
        overflow-wrap: anywhere;
    }
    .ubicacion { color: #536176; }
    .datos {
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 16px;
        margin-top: 20px;
    }
    .datos strong { overflow-wrap: anywhere; }
    .alerta, .aviso {
        padding: 10px;
        border-radius: 7px;
        font-weight: 600;
    }
    .alerta { background: #ffe3e3; color: #a32121; }
    .aviso { background: #ffecd2; color: #8a4c10; }
    footer {
        margin-top: 30px;
        color: #5b6779;
        font-size: 13px;
    }
    
    .auditoria {
        margin-top: 32px;
        background: white;
        border-radius: 12px;
        padding: 22px;
        box-shadow: 0 3px 15px #10243d12;
    }

    .auditoria h2 {
        margin-top: 0;
    }

    .descripcion {
        color: #5b6779;
        font-size: 14px;
    }

    .tabla-contenedor {
        overflow-x: auto;
        margin-top: 18px;
    }

    table {
        width: 100%;
        border-collapse: collapse;
        font-size: 13px;
    }

    th, td {
        padding: 12px;
        text-align: left;
        border-bottom: 1px solid #e4e9f0;
        vertical-align: top;
    }

    th {
        background: #edf2f8;
        color: #243650;
        font-weight: 700;
    }

    tbody tr:hover {
        background: #f7f9fc;
    }
    @keyframes pulso {
        50% { box-shadow: 0 0 0 4px #17865755; }
    }
</style>
</head>
<body>
<header>
    <h1>Water Management</h1>
    <p>Central de monitorización de estaciones de riego</p>
</header>
<main>
    <section class="resumen">
        <div class="indicador"><small>Estaciones</small><strong>${total}</strong></div>
        <div class="indicador"><small>Disponibles</small><strong>${disponibles}</strong></div>
        <div class="indicador"><small>Regando</small><strong>${regando}</strong></div>
        <div class="indicador"><small>Alertas meteorológicas</small><strong>${alertas}</strong></div>
    </section>
    <h2>Estado de las estaciones</h2>
    <section class="estaciones">
        ${tarjetas || "<p>No hay estaciones registradas.</p>"}
    </section>
    <section class="auditoria">
        <h2>Riegos en curso</h2>
        <p class="descripcion">
            Caudal, volumen acumulado y operario de cada riego activo.
        </p>

        <div class="tabla-contenedor">
            <table>
                <thead>
                    <tr>
                        <th>Estación</th>
                        <th>Operario</th>
                        <th>Caudal</th>
                        <th>Volumen acumulado</th>
                        <th>Duración</th>
                    </tr>
                </thead>
                <tbody>
                    ${filasRiegos || `
                        <tr>
                            <td colspan="5">No hay riegos activos.</td>
                        </tr>
                    `}
                </tbody>
            </table>
        </div>
    </section>
    
    <section class="auditoria">
        <h2>Historial de riegos finalizados</h2>
        <p class="descripcion">
            Últimos 20 riegos terminados registrados por Central.
        </p>

        <div class="tabla-contenedor">
            <table>
                <thead>
                    <tr>
                        <th>Fecha (UTC)</th>
                        <th>Solicitud</th>
                        <th>Estación</th>
                        <th>Operario</th>
                        <th>Motivo</th>
                        <th>Duración</th>
                        <th>Volumen</th>
                    </tr>
                </thead>
                <tbody>
                    ${filasHistorialRiegos || `
                        <tr>
                            <td colspan="7">
                                No hay riegos finalizados registrados.
                            </td>
                        </tr>
                    `}
                </tbody>
            </table>
        </div>
    </section>
    <section class="auditoria">
        <h2>Operarios registrados</h2>
        <p class="descripcion">
            Operarios registrados en la base de datos de Central.
        </p>

        <div class="tabla-contenedor">
            <table>
                <thead>
                    <tr>
                        <th>Identificador</th>
                        <th>Estado en Central</th>
                    </tr>
                </thead>
                <tbody>
                    ${filasOperarios || `
                        <tr>
                            <td colspan="2">No hay operarios registrados.</td>
                        </tr>
                    `}
                </tbody>
            </table>
        </div>
    </section>
    <section class="auditoria">
        <h2>Historial de auditoría</h2>
        <p class="descripcion">
            Últimos 20 acontecimientos registrados por Central.
        </p>

        <div class="tabla-contenedor">
            <table>
                <thead>
                    <tr>
                        <th>Fecha y hora (UTC)</th>
                        <th>Actor</th>
                        <th>Acción</th>
                        <th>Resultado</th>
                        <th>Descripción</th>
                    </tr>
                </thead>
                <tbody>
                    ${filasAuditoria || `
                        <tr>
                            <td colspan="5">
                                No hay eventos de auditoría registrados.
                            </td>
                        </tr>
                    `}
                </tbody>
            </table>
        </div>
    </section>
    <footer>
        Datos consultados en SQLite. Actualización cada 5 segundos.
        Panel de solo lectura.
    </footer>
</main>
</body>
</html>`);

        } catch (error) {
            console.error("Error en el panel:", error.message);
            res.status(503).send("No se puede consultar el estado de Central.");
        } finally {
            if (db) db.close();
        }
    });
}

module.exports = { registrarPanel };
