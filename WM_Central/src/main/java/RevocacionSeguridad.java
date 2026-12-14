import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;

public final class RevocacionSeguridad {

    private RevocacionSeguridad() {
    }

    // Revocamos la clave y registramos el bloqueo de seguridad
    // dentro de una misma transaccion SQLite.
    public static boolean revocar(String estacion)
            throws SQLException {

        if (estacion == null ||
                !estacion.matches("[A-Za-z0-9_-]{1,48}")) {
            return false;
        }

        try (Connection conexion = BaseDatos.conectar()) {

            conexion.setAutoCommit(false);

            try {
                // Comprobamos que exista una clave vigente.
                boolean tieneClave;

                try (PreparedStatement consulta = conexion.prepareStatement("""
                                 SELECT 1
                                 FROM claves_ws
                                 WHERE estacion = ?
                                   AND revocada = 0
                                   AND clave_base64 IS NOT NULL
                                 """)) {

                    consulta.setString(1, estacion);

                    try (ResultSet resultado = consulta.executeQuery()) {
                        tieneClave = resultado.next();
                    }
                }

                if (!tieneClave) {
                    conexion.rollback();
                    return false;
                }

                String fecha = Instant.now().toString();

                // Invalidamos la clave actual conservando su version.
                try (PreparedStatement actualizar = conexion.prepareStatement("""
                                 UPDATE claves_ws
                                 SET revocada = 1,
                                     clave_base64 = NULL,
                                     actualizada_utc = ?
                                 WHERE estacion = ?
                                   AND revocada = 0
                                 """)) {

                    actualizar.setString(1, fecha);
                    actualizar.setString(2, estacion);

                    if (actualizar.executeUpdate() != 1) {
                        throw new SQLException("No se pudo revocar la clave");
                    }
                }

                // Registramos el bloqueo sin alterar el bloqueo administrativo.
                try (PreparedStatement bloquear = conexion.prepareStatement("""
                                 INSERT INTO bloqueos_seguridad
                                     (estacion, bloqueada, motivo,
                                      actualizada_utc)
                                 VALUES (?, 1, 'CLAVE_REVOCADA', ?)
                                 ON CONFLICT(estacion) DO UPDATE SET
                                     bloqueada = 1,
                                     motivo = 'CLAVE_REVOCADA',
                                     actualizada_utc = excluded.actualizada_utc
                                 """)) {

                    bloquear.setString(1, estacion);
                    bloquear.setString(2, fecha);
                    bloquear.executeUpdate();
                }

                // Si estaba disponible, dejamos de admitir nuevos riegos.
                // No cambiamos directamente un estado REGANDO.
                try (PreparedStatement estado =conexion.prepareStatement("""
                                 UPDATE estaciones
                                 SET estado = 'FUERA_SERVICIO'
                                 WHERE id = ?
                                   AND estado = 'DISPONIBLE'
                                 """)) {

                    estado.setString(1, estacion);
                    estado.executeUpdate();
                }

                // Registramos la operacion dentro de la misma transaccion.
                try (PreparedStatement auditoria = conexion.prepareStatement("""
                                 INSERT INTO auditoria
                                     (fecha_hora_utc, actor, ip_origen,
                                      accion, resultado, descripcion)
                                 VALUES (?, 'ADMIN', NULL,
                                         'REVOCACION_CLAVE', 'CORRECTO', ?)
                                 """)) {

                    auditoria.setString(1, fecha);
                    auditoria.setString(2, "Clave revocada para la estacion " + estacion);
                    auditoria.executeUpdate();
                }

                conexion.commit();
                return true;

            } catch (SQLException error) {
                conexion.rollback();
                throw error;
            }
        }
    }
}
