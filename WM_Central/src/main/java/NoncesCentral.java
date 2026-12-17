import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Registra los nonces ya utilizados por cada estacion y version AES.
 * La restriccion PRIMARY KEY impide aceptar dos veces el mismo mensaje,
 * incluso cuando llegan conexiones concurrentes.
 */
public final class NoncesCentral {

    private NoncesCentral() {
    }

    public static void crearTabla() throws SQLException {
        String sql = """
            CREATE TABLE IF NOT EXISTS nonces_central (
                estacion TEXT NOT NULL,
                version INTEGER NOT NULL,
                nonce TEXT NOT NULL,
                PRIMARY KEY (estacion, version, nonce)
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement()) {
            sentencia.executeUpdate(sql);
        }
    }

    /**
     * Devuelve true solo la primera vez que se registra un nonce.
     * Debe ejecutarse despues de comprobar la autenticidad AES-GCM
     * y antes de realizar la operacion solicitada.
     */
    public static boolean registrar(
            String estacion, int version, String nonce
    ) throws SQLException {

        String sql = """
            INSERT OR IGNORE INTO nonces_central
                (estacion, version, nonce)
            VALUES (?, ?, ?)
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);
            sentencia.setInt(2, version);
            sentencia.setString(3, nonce);

            return sentencia.executeUpdate() == 1;
        }
    }
}