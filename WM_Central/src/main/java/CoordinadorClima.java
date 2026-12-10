
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

public class CoordinadorClima implements Runnable {

    private final String direccionKafka;

    public CoordinadorClima(String direccionKafka) {
        this.direccionKafka = direccionKafka;
    }

    @Override
    public void run() {

        try (ProductorKafka productor =
                     new ProductorKafka(direccionKafka)) {

            while (!Thread.currentThread().isInterrupted()) {

                try {
                    aplicarAlertas(productor);
                    Thread.sleep(2000);

                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();

                } catch (Exception error) {
                    System.err.println("Error en el coordinador meteorologico: " + error.getMessage());

                    Thread.sleep(2000);
                }
            }

        } catch (Exception error) {
            System.err.println("No se pudo iniciar el coordinador meteorologico: " + error.getMessage());
        }
    }

    private void aplicarAlertas(ProductorKafka productor)
            throws Exception {

        List<String[]> estaciones = new ArrayList<>();
        
        // Obtenemos las estaciones con una alerta activa pendiente.
        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement("""
                     SELECT estacion, alerta
                     FROM clima_ws
                     WHERE pendiente = 1
                     """);
             ResultSet resultado = sentencia.executeQuery()) {

            while (resultado.next()) {
                estaciones.add(new String[] {
                        resultado.getString("estacion"),
                        resultado.getString("alerta")
                });            }
        }

        
        for (String[] registro : estaciones) {

            String estacion = registro[0];
            boolean alertaActiva = "1".equals(registro[1]);

            // No actuamos mientras exista un riego o solicitud ocupando la estacion.
            if (SolicitudesActivas.estacionOcupada(estacion)) {
                continue;
            }

            String estado = BaseDatos.obtenerEstadoEstacion(estacion);

            if ("REGANDO".equals(estado)
                    || "DESCONECTADA".equals(estado)) {
                continue;
            }

            if (alertaActiva) {

                // Si la alerta ha cambiado mientras consultabamos, no actuamos.
                if (!BaseDatos.tieneAlertaClimatica(estacion)) {
                    continue;
                }

                if (!"DISPONIBLE".equals(estado)
                        && !"FUERA_SERVICIO".equals(estado)) {
                    continue;
                }

                // Conservamos el bloqueo administrativo, si existe.
                if ("DISPONIBLE".equals(estado)) {
                    boolean cambiado = BaseDatos.cambiarEstadoSi(
                            estacion,
                            "DISPONIBLE",
                            "FUERA_SERVICIO"
                    );

                    if (!cambiado) {
                        continue;
                    }
                }

                productor.enviarOrdenEstacion(estacion, "BLOQUEAR#MET-" + java.util.UUID.randomUUID().toString().substring(0, 8) + "#" + estacion);

                marcarProcesada(estacion, true);

                System.out.println("Bloqueo meteorologico aplicado a " + estacion);

            } else {

                // No cancelamos una alerta que haya vuelto a activarse.
                if (BaseDatos.tieneAlertaClimatica(estacion)) {
                    continue;
                }

                if ("FUERA_SERVICIO".equals(estado)) {

                    if (puedeRestaurar(estacion)) {

                        // Orden reconocida por Engine: activar por clima.
                        productor.enviarOrdenEstacion(estacion,"ACTIVAR#MET-" + java.util.UUID.randomUUID().toString().substring(0, 8) + "#" + estacion);

                        boolean restaurada = BaseDatos.restaurarTrasClima(estacion);

                        if (!restaurada) {
                            continue;
                        }

                        System.out.println("Estacion restaurada tras cancelar el clima: " + estacion);

                    } else {

                        System.out.println("Alerta cancelada en " + estacion + ", pero se conserva otro bloqueo.");
                    }

                }
                marcarProcesada(estacion, false);
            }
        }
    }

    // Solo restauramos estaciones fuera de servicio sin bloqueo manual.
    private boolean puedeRestaurar(String estacion) throws Exception {

        String sql = """
            SELECT 1
            FROM estaciones
            WHERE id = ?
            AND estado = 'FUERA_SERVICIO'
            AND bloqueada = 0
            AND NOT EXISTS (
                SELECT 1
                FROM bloqueos_seguridad
                WHERE bloqueos_seguridad.estacion = estaciones.id
                    AND bloqueos_seguridad.bloqueada = 1
            )
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);

            try (ResultSet resultado = sentencia.executeQuery()) {
                return resultado.next();
            }
        }
    }

    // Eliminamos la marca pendiente solo si no ha cambiado la alerta.
    private void marcarProcesada(String estacion, boolean activa)
            throws Exception {

        String sql = """
            UPDATE clima_ws
            SET pendiente = 0
            WHERE estacion = ?
              AND alerta = ?
            """;

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement(sql)) {

            sentencia.setString(1, estacion);
            sentencia.setInt(2, activa ? 1 : 0);

            sentencia.executeUpdate();
        }
    }
}
