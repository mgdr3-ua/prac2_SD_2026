
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;

public final class Auditoria {

    private Auditoria() {
        // Evitamos crear objetos de esta clase auxiliar.
    }

    // Crea la tabla de auditoría si todavía no existe.
    public static void crearTabla() throws SQLException {

        String sql = """
            CREATE TABLE IF NOT EXISTS auditoria (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fecha_hora_utc TEXT NOT NULL,
                actor TEXT NOT NULL,
                ip_origen TEXT,
                accion TEXT NOT NULL,
                resultado TEXT NOT NULL,
                descripcion TEXT NOT NULL
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Guarda un acontecimiento en la base de datos.
    public static void registrar(
            String actor,
            String ipOrigen,
            String accion,
            String resultado,
            String descripcion) throws SQLException {

        String sql = """
            INSERT INTO auditoria
                (fecha_hora_utc, actor, ip_origen,
                 accion, resultado, descripcion)
            VALUES (?, ?, ?, ?, ?, ?)
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia =
                     conexion.prepareStatement(sql)) {

            sentencia.setString(1, Instant.now().toString());
            sentencia.setString(2, actor);
            sentencia.setString(3, ipOrigen);
            sentencia.setString(4, accion);
            sentencia.setString(5, resultado);
            sentencia.setString(6, descripcion);

            sentencia.executeUpdate();
        }
    }
}
