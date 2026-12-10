import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.UUID;

public class MenuCentral extends Thread {
    private final String kafka;

    public MenuCentral(String kafka) { this.kafka = kafka; }

    private List<String> destinos(Scanner teclado) throws SQLException {
        System.out.print("ID de estacion (o TODAS): ");
        String id = teclado.nextLine().trim();
        if (id.equalsIgnoreCase("TODAS") || id.equals("*")) {
            return BaseDatos.listarIdsEstaciones();
        }
        return id.isBlank() ? List.of() : List.of(id);
    }

    @Override
    public void run() {
        Scanner teclado = new Scanner(System.in);
        try (ProductorKafka productor = new ProductorKafka(kafka)) {
            while (true) {
                System.out.println("\n=== MENU CENTRAL ===");
                System.out.println("1. Consultar estaciones");
                System.out.println("2. Bloquear una o TODAS");
                System.out.println("3. Activar una o TODAS");
                System.out.println("4. Iniciar riego en una o TODAS");
                System.out.println("5. Consultar estado de claves AES");
                System.out.println("6. Revocar clave AES de una estacion");
                System.out.println("0. Salir del menu (CENTRAL sigue activa)");
                System.out.print("Opcion: ");
                if (!teclado.hasNextLine()) return;
                String opcion = teclado.nextLine().trim();
                try {
                    if (opcion.equals("0")) return;
                    if (opcion.equals("1")) {
                        ConsultarEstaciones.mostrarEstaciones();
                        continue;
                    }

                    if (opcion.equals("5")) {
                        System.out.println("\n=== ESTADO DE CLAVES AES ===");
                        for (String id : BaseDatos.listarIdsEstaciones()) {

                            String estadoClave = ClavesEstaciones.consultarEstado(id);

                            System.out.println("Estacion: " + id + " | Clave: " + estadoClave);
                        }
                        continue;
                    }

                    if (opcion.equals("6")) {

                        System.out.print("ID de la estacion: ");
                        String id = teclado.nextLine().trim();

                        // Comprobamos que la estacion exista.
                        if (id.isEmpty() || BaseDatos.obtenerEstadoEstacion(id) == null) {

                            System.out.println("Estacion desconocida.");
                            continue;
                        }

                        String estadoClave = ClavesEstaciones.consultarEstado(id);

                        // No podemos revocar una clave que no existe o ya esta revocada.
                        if (!"VIGENTE".equals(estadoClave)) {

                            System.out.println("No se puede revocar la clave de " + id + ". Estado actual: " + estadoClave);

                            Auditoria.registrar(
                                    "ADMIN",
                                    null,
                                    "REVOCACION_CLAVE",
                                    "RECHAZADO",
                                    "Estacion " + id
                                    + ": no existe una clave vigente"
                            );

                            continue;
                        }

                        // Por ahora evitamos revocar durante un riego activo.
                        // La coordinacion con Engine se completara en la integracion.
                        if ("REGANDO".equals(BaseDatos.obtenerEstadoEstacion(id)) || SolicitudesActivas.estacionOcupada(id)) {

                            System.out.println("No se puede revocar mientras la estacion " + id + " tiene un riego en curso.");

                            Auditoria.registrar(
                                    "ADMIN",
                                    null,
                                    "REVOCACION_CLAVE",
                                    "RECHAZADO",
                                    "Estacion " + id + ": riego activo"
                            );

                            continue;
                        }

                        System.out.print("Confirmar revocacion de " + id + " (SI/NO): ");

                        String confirmacion = teclado.nextLine().trim();

                        if (!confirmacion.equalsIgnoreCase("SI")) {
                            System.out.println("Operacion cancelada.");
                            continue;
                        }

                        // Revocamos la clave, aplicamos el bloqueo y auditamos
                        // dentro de una unica transaccion SQLite.
                        boolean revocada = RevocacionSeguridad.revocar(id);

                        if (revocada) {
                            System.out.println("Clave de " + id + " revocada correctamente.");
                            System.out.println("La estacion requiere una nueva autenticacion.");

                        } else {
                            System.out.println("No se ha podido revocar la clave de " + id);
                        }
                        continue;
                    }

                    if (!opcion.equals("2") && !opcion.equals("3") && !opcion.equals("4")) {
                        System.out.println("Opcion desconocida.");
                        continue;
                    }
                    List<String> estaciones = destinos(teclado);
                    if (estaciones.isEmpty()) {
                        System.out.println("No hay estaciones para esa operacion.");
                        continue;
                    }
                    int duracion = 0;
                    if (opcion.equals("4")) {
                        System.out.print("Duracion del riego (segundos): ");
                        try {
                            duracion = Integer.parseInt(teclado.nextLine().trim());
                            if (duracion <= 0) throw new NumberFormatException();
                        } catch (NumberFormatException e) {
                            System.out.println("Duracion incorrecta.");
                            continue;
                        }
                    }
                    for (String est : estaciones) {
                        if (opcion.equals("2")) {
                            if (BaseDatos.bloquearEstacion(est)) {
                                String orden = "BLOQUEAR#ADM-" + UUID.randomUUID().toString().substring(0, 8) + "#" + est;
                                productor.enviarOrdenEstacion(est, orden);
                                System.out.println("La Central ha enviado una orden de bloqueo a la estación " + est + ".");

                                // Guardamos la orden de bloqueo realizada desde el menu de Central.
                                Auditoria.registrar(
                                    "ADMIN",
                                    null,
                                    "BLOQUEO_ESTACION",
                                    "ORDEN_ENVIADA",
                                    "Orden de bloqueo enviada a la estacion " + est
                                );

                            } else System.out.println("No se puede bloquear: " + est);
                        } else if (opcion.equals("3")) {
                            if (BaseDatos.activarEstacion(est)) {
                                String orden = "ACTIVAR#ADM-" + UUID.randomUUID().toString().substring(0, 8) + "#" + est;
                                productor.enviarOrdenEstacion(est, orden);
                                System.out.println("La Central ha enviado una orden de activación a la estación " + est + ".");

                                // Registramos que se ha enviado una orden para activar la estacion.
                                Auditoria.registrar(
                                    "ADMIN",
                                    null,
                                    "ACTIVACION_ESTACION",
                                    "ORDEN_ENVIADA",
                                    "Orden de activacion enviada a la estacion " + est
                                );

                            } else System.out.println("No se puede activar: " + est);
                        } else {
                            // Misma ruta de validacion que WM_FO (no saltar autorizacion).
                            if (BaseDatos.estacionDisponible(est)) {
                                String solicitud = "SOLICITAR#SOL-" + UUID.randomUUID().toString().substring(0, 8)
                                        + "#ADMIN#" + est + "#" + duracion;
                                productor.enviarSolicitudRiego("ADMIN", solicitud);
                                System.out.println("Solicitud administrativa enviada. " + TextoConsola.describir(solicitud));
                            } else System.out.println("Estacion no disponible: " + est);
                        }
                    }
                } catch (SQLException e) {
                    System.err.println("Error SQLite: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            System.err.println("Error en menu CENTRAL: " + e.getMessage());
        }
    }
}
