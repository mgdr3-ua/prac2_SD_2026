
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Implementa el Monitor de una estación de riego de WaterManagement.
 *
 * Se encarga de registrar la estación en CENTRAL mediante TCP y supervisar
 * periódicamente el funcionamiento de su Engine.
 * Utiliza mensajes PING para comprobar el estado del motor y comunica
 * a CENTRAL las incidencias detectadas y su posterior resolución.
 *
 * Permanece a la espera de nuevas conexiones si el Engine se desconecta,
 * permitiendo su reconexión sin reiniciar el Monitor.
 */
public class WM_WS_M {

    // Datos de conexión con CENTRAL e identificador de la estación supervisada.
    private static String ipCentral;
    private static int puertoCentral;
    private static String idEstacion;

    // Cada peticion al servidor de CENTRAL utiliza una conexion corta.

    /**
     * Envía una notificación a CENTRAL mediante una conexión TCP.
     * Establece una conexión con tiempos máximos de espera de 3 segundos,
     * transmite el mensaje y comprueba la respuesta recibida.
     *
     * La conexión se cierra automáticamente al finalizar la operación.
     */
    private static String describirMensaje(String mensaje) {
        String[] campos = mensaje.split("#", -1);
        if (campos.length == 3) {
            String id = campos[1];
            switch (campos[0]) {
                case "REGISTRO": return "La estación " + id + " solicita registrarse desde " + campos[2] + ".";
                case "ESTADO": return "La estación " + id + " comunica su nuevo estado: " + campos[2].replace('_', ' ') + ".";
                case "AVERIA": return "FUGA".equals(campos[2])
                        ? "Se ha detectado una fuga en la estación " + id + ". Se notifica a la Central."
                        : "La estación " + id + " informa de que la avería ha sido resuelta.";
                default: break;
            }
        }
        return "La estación " + idEstacion + " ha enviado un mensaje no reconocido: "
                + String.join(", ", campos) + ".";
    }

    private static boolean notificarCentral(String mensaje) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(ipCentral, puertoCentral), 3000);
            socket.setSoTimeout(3000);
            DataOutputStream salida = new DataOutputStream(socket.getOutputStream());
            DataInputStream entrada = new DataInputStream(socket.getInputStream());
            salida.writeUTF(mensaje);
            salida.flush();
            String respuesta = entrada.readUTF();
            System.out.println(describirMensaje(mensaje));
            String[] estadoRespuesta = respuesta.split("#", -1);
            if (estadoRespuesta.length == 3) {
                if ("OK".equals(estadoRespuesta[1])) {
                    String[] datosEnviados = mensaje.split("#", -1);
                    if (datosEnviados.length == 3 && "REGISTRO".equals(datosEnviados[0])) {
                        System.out.println("La estación " + idEstacion + " se ha registrado correctamente desde " + datosEnviados[2] + ".");
                    } else {
                        System.out.println("La Central ha confirmado la operación de la estación " + idEstacion + ". " + estadoRespuesta[2] + ".");
                    }
                } else {
                    System.out.println("La Central ha rechazado la operación de la estación " + idEstacion + ". Motivo: " + estadoRespuesta[2] + ".");
                }
            } else {
                System.out.println("La Central ha enviado una respuesta no reconocida a la estación " + idEstacion + ".");
            }
            return respuesta.startsWith("STATUS#OK#");
        } catch (IOException e) {
            System.err.println("La estación " + idEstacion + " no puede comunicarse con la Central: " + e.getMessage());
            return false;
        }
    }

    /**
     * Punto de entrada del Monitor.
     * Recibe los parámetros de conexión, registra la estación en CENTRAL
     * y abre un servidor TCP para aceptar conexiones de su Engine.
     *
     * Una vez conectado, supervisa periódicamente su estado y notifica
     * las incidencias o recuperaciones detectadas.
     */
    public static void main(String[] args) {

        // Validación de los argumentos necesarios para iniciar el Monitor.
        if (args.length != 4 && args.length != 5) {
            System.out.println("Uso: java WM_WS_M <puerto_monitor> <ip_central> <puerto_central> <id_estacion> [ubicacion]");
            return;
        }

        int puertoMonitor;
        try {
            puertoMonitor = Integer.parseInt(args[0]);
            puertoCentral = Integer.parseInt(args[2]);
        } catch (NumberFormatException e) {
            System.err.println("Los puertos deben ser numeros.");
            return;
        }
        ipCentral = args[1];
        idEstacion = args[3];
        String ubicacion = args.length == 5 ? args[4] : "River Park";

        // Release 2: alta previa segura en Registry. En entornos Release 1, se conserva
        // el registro heredado, pero NO cumple por si solo autenticacion de Release 2.
        if (RegistryClient.enabled()) {
            try { RegistryClient.ensureRegistered(idEstacion, ubicacion); }
            catch (Exception e) {
                System.err.println("WM_Registry no responde o ha rechazado el registro: " + e.getMessage());
                System.err.println("No se iniciara el Monitor sin credenciales validas.");
                return;
            }
        }

        // La autenticacion Central <-> WS y el intercambio de claves cifradas
        // corresponden a la integracion Release 2 con el modulo de seguridad.
        if (!notificarCentral("REGISTRO#" + idEstacion + "#" + ubicacion)) {
            System.err.println("No se ha podido registrar la estación " + idEstacion + ". El Monitor no se iniciará.");
            return;
        }

        // Hasta recibir OK del Engine, CENTRAL no debe considerar la estacion disponible.
        notificarCentral("ESTADO#" + idEstacion + "#DESCONECTADA");

        // Servidor TCP que permanece escuchando conexiones del Engine.
        try (ServerSocket servidor = new ServerSocket(puertoMonitor)) {
            System.out.println("El Monitor de la estación " + idEstacion + " espera al Engine en el puerto " + puertoMonitor + ".");
            boolean incidenciaNotificada = false;
            while (!Thread.currentThread().isInterrupted()) {
                System.out.println("La estación " + idEstacion + " está esperando la conexión o reconexión de su Engine.");
                try (Socket engine = servidor.accept()) {
                    engine.setSoTimeout(10000); // El primer arranque Kafka puede tardar unos segundos.
                    DataInputStream entrada = new DataInputStream(engine.getInputStream());
                    DataOutputStream salida = new DataOutputStream(engine.getOutputStream());

                    // La identidad procede del Monitor, que ya se ha registrado en CENTRAL.
                    salida.writeUTF("ID#" + idEstacion);
                    salida.flush();
                    System.out.println("El Engine de la estación " + idEstacion + " se ha conectado desde " + engine.getRemoteSocketAddress() + ".");
                    boolean primerOK = true;

                    // Supervisión periódica mediante intercambio de mensajes PING/OK.
                    while (true) {
                        salida.writeUTF("PING");
                        salida.flush();
                        String respuesta = entrada.readUTF();
                        engine.setSoTimeout(3000);
                        if ("OK".equals(respuesta)) {

                            // Si existía una incidencia, se notifica su resolución a CENTRAL.
                            if (incidenciaNotificada) {
                                if (notificarCentral("AVERIA#" + idEstacion + "#RESUELTA")) {
                                    incidenciaNotificada = false;
                                }
                            } else if (primerOK) {

                                // La estación pasa a estar disponible tras el primer OK.
                                notificarCentral("ESTADO#" + idEstacion + "#DISPONIBLE");
                            }
                            primerOK = false;
                            System.out.println("El Monitor confirma que el Engine de la estación " + idEstacion + " funciona correctamente.");
                        } else {

                            // Una respuesta distinta de OK se interpreta como incidencia.
                            if (!incidenciaNotificada) {
                                incidenciaNotificada = notificarCentral("AVERIA#" + idEstacion + "#FUGA");
                            }
                            System.out.println("El Monitor ha detectado una incidencia en la estación " + idEstacion + ". Respuesta del Engine: " + respuesta + ".");
                        }
                        Thread.sleep(1000);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (IOException e) {
                    // Incluye cierre de socket y timeout de respuesta: se trata como incidencia.
                    System.err.println("Se ha perdido la conexión o respuesta del Engine de la estación " + idEstacion + ": " + e.getMessage());
                    if (!incidenciaNotificada) {
                        incidenciaNotificada = notificarCentral("AVERIA#" + idEstacion + "#FUGA");
                    }
                    // No salir: aceptar el siguiente Engine en el mismo puerto.
                }
            }
        } catch (IOException e) {
            System.err.println("No se pudo iniciar el Monitor de la estación " + idEstacion + ": " + e.getMessage());
        }
    }
}
