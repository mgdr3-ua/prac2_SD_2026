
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

        List<String> estaciones = new ArrayList<>();

        // Obtenemos las estaciones con una alerta activa pendiente.
        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement("""
                     SELECT estacion
                     FROM clima_ws
                     WHERE alerta = 1 AND pendiente = 1
                     """);
             ResultSet resultado = sentencia.executeQuery()) {

            while (resultado.next()) {
                estaciones.add(resultado.getString("estacion"));
            }
        }

        for (String estacion : estaciones) {

            // Una solicitud reservada tambien cuenta como riego ocupado.
            if (SolicitudesActivas.estacionOcupada(estacion)) {
                continue;
            }

            String estado = BaseDatos.obtenerEstadoEstacion(estacion);

            // No modificamos estaciones desconectadas, con fuga o regando.
            if (!"DISPONIBLE".equals(estado) && !"FUERA_SERVICIO".equals(estado)) {
                continue;
            }

            // Comprobamos nuevamente que la alerta sigue activa.
            if (!BaseDatos.tieneAlertaClimatica(estacion)) {
                continue;
            }

            // El bloqueo se refleja en SQLite sin borrar el bloqueo manual.
            if ("DISPONIBLE".equals(estado)) {
                BaseDatos.cambiarEstadoSi(
                        estacion,
                        "DISPONIBLE",
                        "FUERA_SERVICIO"
                );
            }

            try {
                // Engine recibira el bloqueo cuando no haya riego activo.
                productor.enviarOrdenEstacion(estacion, "BLOQUEAR#CLIMA#" + estacion);

                // Marcamos la alerta como procesada solo si sigue activa.
                try (Connection conexion = BaseDatos.conectar();
                     PreparedStatement sentencia =
                             conexion.prepareStatement("""
                                     UPDATE clima_ws
                                     SET pendiente = 0
                                     WHERE estacion = ?
                                       AND alerta = 1
                                     """)) {

                    sentencia.setString(1, estacion);
                    sentencia.executeUpdate();
                }

                System.out.println("Bloqueo meteorologico aplicado a " + estacion);

            } catch (Exception error) {
                // Si falla Kafka, conservamos pendiente=1 para reintentar.
                System.err.println("No se pudo enviar el bloqueo a " + estacion + ": " + error.getMessage());
            }
        }
    }
}
