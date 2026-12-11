
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;

public final class Auditoria {

    private Auditoria() {
        // solo contiene metodos para trabajar en la auditoria
    }

    // Crea la tabla de auditoria si todavia no existe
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

        // Utilizamos la conexion sqlite que ya tenemos en base de datos
        // La conexion y la sentencia se cierran atuomaticamente
        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Guarda un evento, indicando quien lo realiza, desde donde,
    // que accion se ha producido y cual es el resultado, en la base de datos.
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
             PreparedStatement sentencia = conexion.prepareStatement(sql)) { // permite insertar los datos
                                                                            // sin encadenarlos en la consulta sql

            sentencia.setString(1, Instant.now().toString()); // guardamos fecha y hora actual
            sentencia.setString(2, actor);
            sentencia.setString(3, ipOrigen);
            sentencia.setString(4, accion);
            sentencia.setString(5, resultado);
            sentencia.setString(6, descripcion);

            sentencia.executeUpdate(); //añade evento en la tabla
        }
    }
}
