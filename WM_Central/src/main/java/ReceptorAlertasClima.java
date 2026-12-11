
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// Recibimos y almacenamos las alertas que API_Central envia a WM_Central.
public class ReceptorAlertasClima {

    private static final int PUERTO = 8091;

    private static final String TOKEN =
            System.getenv().getOrDefault("WM_WEATHER_API_TOKEN", "");

    // Creamos una tabla independiente del bloqueo administrativo.
    public static void crearTabla() throws SQLException {

        String sql = """
            CREATE TABLE IF NOT EXISTS clima_ws (
                estacion TEXT PRIMARY KEY,
                ciudad TEXT NOT NULL,
                temperatura REAL NOT NULL,
                lluvia INTEGER NOT NULL,
                alerta INTEGER NOT NULL,
                motivo TEXT NOT NULL,
                pendiente INTEGER NOT NULL DEFAULT 0,
                actualizado_utc TEXT NOT NULL
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Arrancamos un receptor HTTP accesible desde API_Central.
    public static void iniciar() throws IOException {

        if (TOKEN.isBlank()) {
            throw new IllegalStateException(
                    "Falta WM_WEATHER_API_TOKEN en Central"
            );
        }

        HttpServer servidor = HttpServer.create(
                new InetSocketAddress("0.0.0.0", PUERTO), 0
        );

        servidor.createContext(
                "/api/alertas",
                ReceptorAlertasClima::procesar
        );

        servidor.setExecutor(
                java.util.concurrent.Executors.newFixedThreadPool(4)
        );

        servidor.start();

        System.out.println(
                "Receptor meteorologico iniciado en el puerto " + PUERTO
        );
    }

    private static void procesar(HttpExchange peticion)
            throws IOException {

        try {
            if (!"PUT".equals(peticion.getRequestMethod())) {
                responder(peticion, 405,
                        "{\"error\":\"Metodo no permitido\"}");
                return;
            }

            // Comprobamos la credencial del servicio que envia la alerta.
            String autorizacion = peticion.getRequestHeaders()
                    .getFirst("Authorization");

            byte[] recibido = (autorizacion == null ? "" : autorizacion)
                    .getBytes(StandardCharsets.UTF_8);

            byte[] esperado = ("Bearer " + TOKEN)
                    .getBytes(StandardCharsets.UTF_8);

            if (!MessageDigest.isEqual(recibido, esperado)) {
                responder(peticion, 401,
                        "{\"error\":\"No autorizado\"}");
                return;
            }

            // Limitamos el cuerpo para evitar peticiones excesivamente grandes.
            byte[] cuerpoBytes = peticion.getRequestBody()
                    .readNBytes(8193);

            if (cuerpoBytes.length > 8192) {
                responder(peticion, 413,
                        "{\"error\":\"Peticion demasiado grande\"}");
                return;
            }

            String cuerpo = new String(
                    cuerpoBytes, StandardCharsets.UTF_8
            );

            String estacion = leerTexto(cuerpo, "estacion");
            String ciudad = leerTexto(cuerpo, "ciudad");
            String motivo = leerTexto(cuerpo, "motivo");

            Double temperatura = leerNumero(cuerpo, "temperatura");
            Boolean lluvia = leerBooleano(cuerpo, "lluvia");
            Boolean alerta = leerBooleano(cuerpo, "alerta");

            // Validamos nuevamente en Java los datos recibidos.
            if (estacion == null
                    || !estacion.matches("[A-Za-z0-9_-]{1,48}")
                    || ciudad == null
                    || ciudad.isBlank()
                    || ciudad.length() > 100
                    || motivo == null
                    || motivo.length() > 300
                    || temperatura == null
                    || !Double.isFinite(temperatura)
                    || lluvia == null
                    || alerta == null
                    || alerta != (lluvia || temperatura < 0)) {

                responder(peticion, 400,
                        "{\"error\":\"Datos meteorologicos invalidos\"}");
                return;
            }

            String ipOrigen = peticion.getRemoteAddress()
                    .getAddress().getHostAddress();

            // Comprobamos si la estacion existe y registramos la alerta.
            boolean existe;
            boolean cambio;

            try (Connection conexion = BaseDatos.conectar()) {

                try (PreparedStatement consulta = conexion.prepareStatement(
                        "SELECT 1 FROM estaciones WHERE id = ?")) {

                    consulta.setString(1, estacion);

                    try (ResultSet resultado = consulta.executeQuery()) {
                        existe = resultado.next();
                    }
                }

                if (!existe) {
                    responder(peticion, 404,
                            "{\"error\":\"Estacion no registrada\"}");
                    return;
                }

                Boolean alertaAnterior = null;

                try (PreparedStatement consulta = conexion.prepareStatement(
                        "SELECT alerta FROM clima_ws WHERE estacion = ?")) {

                    consulta.setString(1, estacion);

                    try (ResultSet resultado = consulta.executeQuery()) {
                        if (resultado.next()) {
                            alertaAnterior = resultado.getInt(1) == 1;
                        }
                    }
                }

                cambio = alertaAnterior == null
                        ? alerta
                        : !alertaAnterior.equals(alerta);

                String sql = """
                    INSERT INTO clima_ws
                        (estacion, ciudad, temperatura, lluvia,
                         alerta, motivo, pendiente, actualizado_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(estacion) DO UPDATE SET
                        ciudad = excluded.ciudad,
                        temperatura = excluded.temperatura,
                        lluvia = excluded.lluvia,
                        alerta = excluded.alerta,
                        motivo = excluded.motivo,
                        pendiente = CASE
                            WHEN clima_ws.alerta <> excluded.alerta
                            THEN 1
                            ELSE clima_ws.pendiente
                        END,
                        actualizado_utc = excluded.actualizado_utc
                    """;

                try (PreparedStatement insertar =
                             conexion.prepareStatement(sql)) {

                    insertar.setString(1, estacion);
                    insertar.setString(2, ciudad);
                    insertar.setDouble(3, temperatura);
                    insertar.setInt(4, lluvia ? 1 : 0);
                    insertar.setInt(5, alerta ? 1 : 0);
                    insertar.setString(6, motivo);
                    insertar.setInt(7, cambio ? 1 : 0);
                    insertar.setString(8, Instant.now().toString());

                    insertar.executeUpdate();
                }
            }

            // Auditamos las transiciones, no cada consulta repetida de WM_W.
            if (cambio) {
                try {
                    Auditoria.registrar(
                            "WM_W",
                            ipOrigen,
                            "ALERTA_CLIMATICA",
                            alerta ? "ACTIVADA" : "CANCELADA",
                            "Estacion " + estacion
                                    + ", ciudad " + ciudad
                                    + ", motivo " + motivo
                    );
                } catch (SQLException errorAuditoria) {
                    System.err.println(
                            "No se pudo auditar la alerta: "
                                    + errorAuditoria.getMessage()
                    );
                }
            }

            System.out.println(
                    "Informacion meteorologica recibida: "
                            + estacion + ", alerta=" + alerta
            );

            // La alerta esta guardada, pero aun no se ha aplicado al Engine.
            responder(peticion, 202,
                    "{\"resultado\":\"REGISTRADA_PENDIENTE\"}");

        } catch (SQLException error) {
            System.err.println(
                    "Error de SQLite al registrar el clima: "
                            + error.getMessage()
            );

            responder(peticion, 503,
                    "{\"error\":\"Error al registrar la alerta\"}");

        } catch (Exception error) {
            System.err.println(
                    "Error al procesar el clima: " + error.getMessage()
            );

            responder(peticion, 500,
                    "{\"error\":\"Error interno\"}");
        }
    }

    // Extraemos campos de texto simples del JSON enviado por API_Central.
    private static String leerTexto(String json, String clave) {

        Pattern patron = Pattern.compile(
                "\"" + clave + "\"\\s*:\\s*\"([^\"\\\\]*)\""
        );

        Matcher resultado = patron.matcher(json);

        return resultado.find() ? resultado.group(1) : null;
    }

    private static Double leerNumero(String json, String clave) {

        Pattern patron = Pattern.compile(
                "\"" + clave + "\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)"
        );

        Matcher resultado = patron.matcher(json);

        if (!resultado.find()) {
            return null;
        }

        try {
            return Double.valueOf(resultado.group(1));
        } catch (NumberFormatException error) {
            return null;
        }
    }

    private static Boolean leerBooleano(String json, String clave) {

        Pattern patron = Pattern.compile(
                "\"" + clave + "\"\\s*:\\s*(true|false)"
        );

        Matcher resultado = patron.matcher(json);

        return resultado.find()
                ? Boolean.valueOf(resultado.group(1))
                : null;
    }

    private static void responder(
            HttpExchange peticion, int codigo, String json
    ) throws IOException {

        byte[] respuesta = json.getBytes(StandardCharsets.UTF_8);

        peticion.getResponseHeaders().set(
                "Content-Type", "application/json; charset=utf-8"
        );

        peticion.sendResponseHeaders(codigo, respuesta.length);

        try (var salida = peticion.getResponseBody()) {
            salida.write(respuesta);
        }
    }
}
