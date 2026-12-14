import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;

public final class BloqueosSeguridad {

    private BloqueosSeguridad() {
    }

    // Preparamos una tabla para los bloqueos de seguridad.
    // Es independiente de los bloqueos administrativos y climaticos.
    public static void crearTabla() throws SQLException {

        String sql = """
            CREATE TABLE IF NOT EXISTS bloqueos_seguridad (
                estacion TEXT PRIMARY KEY,
                bloqueada INTEGER NOT NULL DEFAULT 0
                    CHECK (bloqueada IN (0, 1)),
                motivo TEXT NOT NULL DEFAULT '',
                actualizada_utc TEXT NOT NULL
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Comprobamos si la estacion tiene una restriccion de seguridad.
    public static boolean estaBloqueada(String estacion) throws SQLException {

        String sql = """
            SELECT bloqueada
            FROM bloqueos_seguridad
            WHERE estacion = ?
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);

            try (ResultSet resultado = sentencia.executeQuery()) {

                return resultado.next() && resultado.getInt("bloqueada") == 1;
            }
        }
    }

    // Aplicamos una restriccion sin modificar el bloqueo administrativo.
    public static void bloquear(String estacion, String motivo) throws SQLException {

        String sql = """
            INSERT INTO bloqueos_seguridad
                (estacion, bloqueada, motivo, actualizada_utc)
            SELECT id, 1, ?, ?
            FROM estaciones
            WHERE id = ?
            ON CONFLICT(estacion) DO UPDATE SET
                bloqueada = 1,
                motivo = excluded.motivo,
                actualizada_utc = excluded.actualizada_utc
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, motivo);
            sentencia.setString(2, Instant.now().toString());
            sentencia.setString(3, estacion);

            if (sentencia.executeUpdate() == 0) {
                throw new SQLException("No existe la estacion " + estacion);
            }
        }
    }

    // Solo retiraremos esta restriccion despues de una
    // nueva autenticacion valida y la instalacion de la clave.
    public static void desbloquear(String estacion) throws SQLException {

        String sql = """
            UPDATE bloqueos_seguridad
            SET bloqueada = 0,
                motivo = '',
                actualizada_utc = ?
            WHERE estacion = ?
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, Instant.now().toString());
            sentencia.setString(2, estacion);

            sentencia.executeUpdate();
        }
    }
}
