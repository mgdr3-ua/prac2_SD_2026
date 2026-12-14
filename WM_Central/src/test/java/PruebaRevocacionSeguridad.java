
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

public class PruebaRevocacionSeguridad {

    private static final String ESTACION = "WS-TEST";

    public static void main(String[] args) throws Exception {

        // La prueba utiliza la base de datos del directorio temporal.
        // No arrancamos el servidor ni los consumidores Kafka.
        BaseDatos.crearTablaEstaciones();
        Auditoria.crearTabla();
        ClavesEstaciones.crearTabla();
        BloqueosSeguridad.crearTabla();

        // Creamos una estacion ficticia en la base de pruebas.
        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement("""
                 INSERT INTO estaciones
                     (id, ubicacion, estado, bloqueada)
                 VALUES (?, 'Zona de pruebas', 'DISPONIBLE', 0)
                 """)) {

            sentencia.setString(1, ESTACION);
            sentencia.executeUpdate();
        }

        // Una estacion sin clave no puede revocarse.
        comprobar(
                !RevocacionSeguridad.revocar(ESTACION),
                "No se revoca una estacion sin clave"
        );

        // Simulamos una clave emitida tras una autenticacion valida.
        // Esto no sustituye la autenticacion real con Registry.
        ClavesEstaciones.Clave clave =
                ClavesEstaciones.renovar(ESTACION);

        comprobar(
                clave.version() == 1
                        && ClavesEstaciones.vigente(ESTACION) != null,
                "Clave AES de prueba creada y vigente"
        );

        // Revocamos la clave y comprobamos su estado.
        comprobar(
                RevocacionSeguridad.revocar(ESTACION),
                "Revocacion realizada"
        );

        comprobar(
                "REVOCADA".equals(
                        ClavesEstaciones.consultarEstado(ESTACION)
                ),
                "Clave marcada como revocada"
        );

        comprobar(
                ClavesEstaciones.vigente(ESTACION) == null,
                "La clave revocada no puede recuperarse"
        );

        comprobar(
                BloqueosSeguridad.estaBloqueada(ESTACION),
                "Bloqueo de seguridad registrado"
        );

        // Comprobamos que no se ha creado un bloqueo administrativo.
        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement("""
                 SELECT estado, bloqueada
                 FROM estaciones
                 WHERE id = ?
                 """)) {

            sentencia.setString(1, ESTACION);

            try (ResultSet resultado = sentencia.executeQuery()) {

                comprobar(
                        resultado.next()
                            && "FUERA_SERVICIO".equals(
                                    resultado.getString("estado"))
                            && resultado.getInt("bloqueada") == 0,
                        "Estacion fuera de servicio sin bloqueo administrativo"
                );
            }
        }

        // Una segunda revocacion no debe volver a ejecutarse.
        comprobar(
                !RevocacionSeguridad.revocar(ESTACION),
                "Revocacion repetida rechazada"
        );

        // Verificamos que solo se registro una revocacion correcta.
        try (Connection conexion = BaseDatos.conectar();
             Statement sentencia = conexion.createStatement();
             ResultSet resultado = sentencia.executeQuery("""
                 SELECT COUNT(*)
                 FROM auditoria
                 WHERE accion = 'REVOCACION_CLAVE'
                   AND resultado = 'CORRECTO'
                 """)) {

            resultado.next();

            comprobar(
                    resultado.getInt(1) == 1,
                    "Revocacion registrada una sola vez en auditoria"
            );
        }

        System.out.println("TODAS LAS PRUEBAS SUPERADAS");
    }

    private static void comprobar(
            boolean condicion,
            String descripcion
    ) {

        if (!condicion) {
            throw new AssertionError(descripcion);
        }

        System.out.println("OK - " + descripcion);
    }
}
