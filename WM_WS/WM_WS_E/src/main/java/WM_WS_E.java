
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Implementa el Engine de una estación de riego de WaterManagement.
 *
 * Establece una conexión TCP con el Monitor para identificarse y responder
 * a las comprobaciones periódicas de estado mediante mensajes PING.
 * Además, utiliza MotorRiego para ejecutar las operaciones de riego y
 * ConsumidorKafka para recibir órdenes a través de Kafka.
 *
 * Emplea hilos independientes para el consumidor Kafka y la entrada
 * por teclado, permitiendo atender estas operaciones simultáneamente
 * sin interrumpir la comunicación de supervisión con el Monitor.
 */
public class WM_WS_E {

    /**
     * Punto de entrada del Engine.
     *
     * Configura la conexión con Kafka y el Monitor, obtiene el identificador
     * de la estación y pone en marcha los hilos necesarios para recibir
     * órdenes y gestionar las operaciones manuales.
     */
    public static void main(String[] args) {
        // Por compatibilidad: sin argumentos funciona en la prueba local antigua.
        if (args.length != 0 && args.length != 3) {
            System.out.println("Uso: WM_WS_E <broker:puerto> <ip_monitor> <puerto_monitor>");
            return;
        }

        // Configuración de los destinos de comunicación según los argumentos recibidos.
        String broker = args.length == 3 ? args[0] : "localhost:9092";
        String ipMonitor = args.length == 3 ? args[1] : "localhost";
        int puertoMonitor;
        try {
            puertoMonitor = args.length == 3 ? Integer.parseInt(args[2]) : 5001;
        } catch (NumberFormatException e) {
            System.err.println("Puerto de monitor incorrecto.");
            return;
        }

        // Conexión TCP persistente con el Monitor para la supervisión del Engine.
        try (Socket socket = new Socket(ipMonitor, puertoMonitor)) {
            DataInputStream entrada = new DataInputStream(socket.getInputStream());
            DataOutputStream salida = new DataOutputStream(socket.getOutputStream());
            socket.setSoTimeout(5000);

            // La identidad de la estacion procede del Monitor ya registrado en CENTRAL.
            String bienvenida = entrada.readUTF();
            if (!bienvenida.startsWith("ID#") || bienvenida.substring(3).isBlank()) {
                throw new IOException("El monitor no ha enviado el ID de estacion.");
            }
            String idEstacion = bienvenida.substring(3);
            System.out.println("El motor de la estación " + idEstacion + " se ha iniciado correctamente. Broker Kafka: " + broker + ".");

            // Estado de avería compartido entre los hilos de ejecución.
            AtomicBoolean averia = new AtomicBoolean(false);
            boolean strict = !"compat".equalsIgnoreCase(System.getenv().getOrDefault("WM_SECURITY_MODE", "strict"));
            SeguridadWS seguridad = new SeguridadWS(idEstacion);
            try (MotorRiego motor = new MotorRiego(broker, idEstacion, averia, seguridad, strict)) {

                // Hilo independiente que consume las órdenes recibidas desde Kafka.
                Thread consumidor = new Thread(new ConsumidorKafka(broker, idEstacion, motor, seguridad, strict),
                        "Kafka-Consumer-" + idEstacion);
                consumidor.setDaemon(true);
                consumidor.start();

                // Hilo dedicado a leer comandos manuales sin bloquear la supervisión TCP.
                Thread teclado = new Thread(() -> {
                    Scanner scanner = new Scanner(System.in);
                    System.out.println("F: fuga | R: resolver fuga | P: parar riego | I: solicitar riego local");
                    while (scanner.hasNextLine()) {
                        String opcion = scanner.nextLine().trim().toUpperCase();
                        try {
                            switch (opcion) {

                                // Simula una fuga y solicita la interrupción del riego.
                                case "F" -> {
                                    motor.notificarFuga();
                                    System.out.println("Se ha simulado una fuga en la estación " + idEstacion + ". Se avisará al Monitor.");
                                }

                                // Elimina el estado de avería para recuperar la estación.
                                case "R" -> {
                                    averia.set(false);
                                    System.out.println("Se ha resuelto la fuga de la estación " + idEstacion + ".");
                                }

                                // Solicita la parada manual del riego activo.
                                case "P" -> motor.pararActual();

                                // Envía una solicitud de riego que deberá autorizar CENTRAL.
                                case "I" -> {
                                    System.out.print("ID de operario registrado: ");
                                    String op = scanner.nextLine().trim();
                                    System.out.print("Duracion (segundos): ");
                                    int duracion = Integer.parseInt(scanner.nextLine().trim());
                                    motor.solicitarRiego(op, duracion);
                                }
                                default -> System.out.println("Opciones: F, R, P, I");
                            }
                        } catch (Exception e) {
                            System.err.println("La estación " + idEstacion + " ha recibido una opción incorrecta: " + e.getMessage());
                        }
                    }
                }, "Teclado-" + idEstacion);
                teclado.setDaemon(true);
                teclado.start();

                // Socket TCP dedicado a salud; el riego usa otros hilos.
                while (true) {
                    String mensaje = entrada.readUTF();
                    if ("PING".equals(mensaje)) {

                        // Responde OK si funciona correctamente o KO si existe una fuga.
                        int version = strict ? seguridad.versionActual() : 0;
                        motor.actualizarClave(version);
                        salida.writeUTF(averia.get() ? "KO" : strict ? (version > 0 ? "OK#" + version + (motor.estaRegando() ? "#REGANDO" : "#IDLE") : "SIN_CLAVE") : "OK");
                        salida.flush();
                    } else {
                        System.err.println("La estación " + idEstacion + " ha recibido un mensaje desconocido del Monitor: " + mensaje + ".");
                    }
                }
            }
        } catch (IOException e) {

            // Informa de la pérdida de comunicación con el Monitor.
            System.err.println("Se ha perdido la conexión del Engine con el Monitor: " + e.getMessage());
        }
    }
}
