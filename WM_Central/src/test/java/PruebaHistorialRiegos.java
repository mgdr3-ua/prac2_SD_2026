
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

public class PruebaHistorialRiegos {

    public static void main(String[] args) throws Exception {

        HistorialRiegos.crearTabla();

        boolean primero = HistorialRiegos.registrar(
                "TEST-HISTORIAL-001",
                "WS-TEST",
                "OP-TEST",
                "COMPLETADO",
                60,
                12.5
        );

        comprobar(primero, "Primer registro insertado");

        boolean duplicado = HistorialRiegos.registrar(
                "TEST-HISTORIAL-001",
                "WS-TEST",
                "OP-TEST",
                "COMPLETADO",
                60,
                12.5
        );

        comprobar(!duplicado, "Solicitud duplicada rechazada");

        try (Connection conexion = BaseDatos.conectar();
             PreparedStatement sentencia = conexion.prepareStatement("""
                 SELECT duracion_segundos, volumen_litros, fecha_fin_utc
                 FROM historial_riegos
                 WHERE solicitud = ?
                 """)) {

            sentencia.setString(1, "TEST-HISTORIAL-001");

            try (ResultSet resultado = sentencia.executeQuery()) {

                comprobar(resultado.next(), "Solicitud encontrada");

                comprobar(
                        resultado.getLong("duracion_segundos") == 60,
                        "Duracion almacenada correctamente"
                );

                comprobar(
                        Math.abs(
                            resultado.getDouble("volumen_litros") - 12.5
                        ) < 0.000001,
                        "Volumen almacenado correctamente"
                );

                String fecha = resultado.getString("fecha_fin_utc");

                comprobar(
                        fecha != null && !fecha.isBlank(),
                        "Fecha UTC registrada"
                );

                comprobar(
                        !resultado.next(),
                        "La solicitud aparece una sola vez"
                );
            }
        }

        boolean negativoRechazado = false;

        try {
            HistorialRiegos.registrar(
                    "TEST-NEGATIVO",
                    "WS-TEST",
                    "OP-TEST",
                    "COMPLETADO",
                    -1,
                    5.0
            );
        } catch (IllegalArgumentException e) {
            negativoRechazado = true;
        }

        comprobar(negativoRechazado, "Duracion negativa rechazada");

        System.out.println("TODAS LAS PRUEBAS SUPERADAS");
    }

    private static void comprobar(boolean condicion, String descripcion) {
        if (!condicion) {
            throw new AssertionError(descripcion);
        }

        System.out.println("OK - " + descripcion);
    }
}
