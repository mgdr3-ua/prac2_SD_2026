import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

public class HistorialRiegos {

    // Crea la tabla si todavia no existe.
    public static void crearTabla() throws SQLException {

        String sql = """
            CREATE TABLE IF NOT EXISTS historial_riegos (
                solicitud TEXT PRIMARY KEY,
                estacion TEXT NOT NULL,
                operario TEXT NOT NULL,
                motivo TEXT NOT NULL,
                duracion_segundos INTEGER NOT NULL
                    CHECK (duracion_segundos >= 0),
                volumen_litros REAL NOT NULL
                    CHECK (volumen_litros >= 0),
                fecha_fin_utc TEXT NOT NULL
                    DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {

            sentencia.executeUpdate(sql);
        }
    }

    // Registra una finalizacion una sola vez por solicitud.
    public static boolean registrar(String solicitud, String estacion, String operario, String motivo, long duracionSegundos, double volumenLitros) throws SQLException {

        if (solicitud == null || solicitud.isBlank()
                || estacion == null || estacion.isBlank()
                || operario == null || operario.isBlank()
                || motivo == null || motivo.isBlank()
                || duracionSegundos < 0
                || !Double.isFinite(volumenLitros)
                || volumenLitros < 0) {

            throw new IllegalArgumentException("Datos invalidos de finalizacion de riego");
        }

        String sql = """
            INSERT OR IGNORE INTO historial_riegos (
                solicitud,
                estacion,
                operario,
                motivo,
                duracion_segundos,
                volumen_litros
            ) VALUES (?, ?, ?, ?, ?, ?)
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, solicitud);
            sentencia.setString(2, estacion);
            sentencia.setString(3, operario);
            sentencia.setString(4, motivo);
            sentencia.setLong(5, duracionSegundos);
            sentencia.setDouble(6, volumenLitros);

            // Devuelve false si la solicitud ya estaba registrada.
            return sentencia.executeUpdate() == 1;
        }
    }
}
