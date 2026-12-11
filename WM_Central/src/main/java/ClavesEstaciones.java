import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Base64;

// Gestionamos una clave AES independiente para cada estacion.
public final class ClavesEstaciones {

    // La version permite distinguir una clave nueva de una revocada.
    public record Clave(int version, SecretKey secreta) {}

    private ClavesEstaciones() {
    }

    // Creamos la tabla sin modificar las claves que ya existan.
    public static void crearTabla() throws SQLException {

        String sql = """
            CREATE TABLE IF NOT EXISTS claves_ws (
                estacion TEXT PRIMARY KEY,
                version INTEGER NOT NULL,
                clave_base64 TEXT,
                revocada INTEGER NOT NULL DEFAULT 0,
                actualizada_utc TEXT NOT NULL
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Generamos una clave AES-256 nueva y aumentamos su version.
    // Solo debemos llamar a este metodo tras autenticar la WS.
    public static synchronized Clave renovar(String estacion)
            throws SQLException {

        if (estacion == null || estacion.isBlank()) {
            throw new IllegalArgumentException("El identificador de estacion es obligatorio");
        }

        try {
            KeyGenerator generador = KeyGenerator.getInstance("AES");
            generador.init(256);

            SecretKey nuevaClave = generador.generateKey();

            String claveBase64 = Base64.getEncoder()
                    .encodeToString(nuevaClave.getEncoded());

            try (Connection conexion = BaseDatos.conectar()) {

                conexion.setAutoCommit(false);

                try {
                    String sql = """
                        INSERT INTO claves_ws
                            (estacion, version, clave_base64,
                             revocada, actualizada_utc)
                        VALUES (?, 1, ?, 0, ?)
                        ON CONFLICT(estacion) DO UPDATE SET
                            version = claves_ws.version + 1,
                            clave_base64 = excluded.clave_base64,
                            revocada = 0,
                            actualizada_utc = excluded.actualizada_utc
                        """;

                    try (PreparedStatement sentencia = conexion.prepareStatement(sql)) {

                        sentencia.setString(1, estacion);
                        sentencia.setString(2, claveBase64);
                        sentencia.setString(3, Instant.now().toString());

                        sentencia.executeUpdate();
                    }

                    int version;

                    try (PreparedStatement sentencia = conexion.prepareStatement("SELECT version FROM claves_ws WHERE estacion = ?")) {

                        sentencia.setString(1, estacion);

                        try (ResultSet resultado = sentencia.executeQuery()) {

                            if (!resultado.next()) {
                                throw new SQLException("No se ha podido crear la clave");
                            }

                            version = resultado.getInt("version");
                        }
                    }

                    conexion.commit();

                    return new Clave(version, nuevaClave);

                } catch (Exception error) {

                    conexion.rollback();
                    throw error;
                }
            }

        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(
                    "AES-256 no esta disponible", error
            );
        }
    }

    // Recuperamos la clave actual de una estacion autenticada.
    // Las claves revocadas nunca se devuelven.
    public static Clave vigente(String estacion)
            throws SQLException {

        String sql = """
            SELECT version, clave_base64
            FROM claves_ws
            WHERE estacion = ?
              AND revocada = 0
              AND clave_base64 IS NOT NULL
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);

            try (ResultSet resultado = sentencia.executeQuery()) {

                if (!resultado.next()) {
                    return null;
                }

                int version = resultado.getInt("version");

                byte[] bytes = Base64.getDecoder().decode(
                        resultado.getString("clave_base64")
                );

                SecretKey clave = new SecretKeySpec(bytes, "AES");

                return new Clave(version, clave);
            }
        }
    }

    // Revocamos la clave vigente sin borrar su numero de version.
    public static boolean revocar(String estacion)
            throws SQLException {

        String sql = """
            UPDATE claves_ws
            SET revocada = 1,
                clave_base64 = NULL,
                actualizada_utc = ?
            WHERE estacion = ?
              AND revocada = 0
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, Instant.now().toString());
            sentencia.setString(2, estacion);

            return sentencia.executeUpdate() > 0;
        }
    }


    // Consultamos el estado de la clave sin recuperar su valor secreto.
    public static String consultarEstado(String estacion)
            throws SQLException {

        String sql = """
            SELECT revocada
            FROM claves_ws
            WHERE estacion = ?
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);

            try (ResultSet resultado = sentencia.executeQuery()) {

                if (!resultado.next()) {
                    return "SIN_CLAVE";
                }

                return resultado.getInt("revocada") == 1
                        ? "REVOCADA"
                        : "VIGENTE";
            }
        }
    }

}
