
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Implementa el módulo FO (Field Operator) de WaterManagement.
 * Permite a los operarios solicitar riegos, consultar las estaciones
 * disponibles y procesar solicitudes almacenadas en ficheros.
 *
 * Utiliza Kafka para comunicarse de forma asíncrona con CENTRAL,
 * enviando peticiones y recibiendo notificaciones de su resultado.
 */
public class WM_FO {

    private final String broker;
    private final String idOperario;

    private final KafkaProducer<String, String> productor;

    // Guardamos las solicitudes pendientes de terminar
    // Cada identificador se asocia a un CompletableFuture que recibirá el resultado.
    private final ConcurrentHashMap<String, CompletableFuture<String>>
            pendientes = new ConcurrentHashMap<>();

    // Respuestas a las consultas de disponibilidad.
    private final ConcurrentHashMap<String, CompletableFuture<String>> consultas =
            new ConcurrentHashMap<>();

    // Permite esperar a que el consumidor Kafka tenga particiones asignadas.
    private final CountDownLatch consumidorPreparado =
            new CountDownLatch(1);

    /**
     * Inicializa el operario y configura su productor Kafka.
     */
    public WM_FO(String broker, String idOperario) {

        this.broker = broker;
        this.idOperario = idOperario;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        productor = new KafkaProducer<>(props);
    }

    // Escuchamos las notificaciones dirigidas a este operario

    /**
     * Inicia un hilo independiente para recibir notificaciones de Kafka.
     * El consumidor escucha el tópico notificaciones-operarios,
     * filtra los mensajes según el identificador del operario
     * y completa las solicitudes o consultas pendientes.
     *
     * Los offsets se confirman manualmente después de procesar
     * los mensajes recibidos.
     */
    public void escucharNotificaciones() {

        Thread hilo = new Thread(() -> {

            Properties props = new Properties();

            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
            props.put(ConsumerConfig.GROUP_ID_CONFIG,
                    "operario-" + idOperario);

            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class.getName());

            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    StringDeserializer.class.getName());

            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

            try (KafkaConsumer<String, String> consumidor =
                    new KafkaConsumer<>(props)) {

                consumidor.subscribe(
                        List.of("notificaciones-operarios")
                );

                System.out.println("El operario " + idOperario + " está esperando notificaciones de la Central.");

                while (!Thread.currentThread().isInterrupted()) {

                    var mensajes = consumidor.poll(Duration.ofMillis(500));

                    // Ya tenemos particiones asignadas y podemos solicitar
                    if (!consumidor.assignment().isEmpty()) {
                        consumidorPreparado.countDown();
                    }

                    for (ConsumerRecord<String, String> registro : mensajes) {

                        // Los mensajes utilizan campos separados mediante '#'.
                        String[] campos = registro.value().split("#", -1);

                        // Formato: TIPO#SOLICITUD#OPERARIO#ESTACION...
                        if (campos.length < 4) {
                            continue;
                        }

                        // Se descartan las notificaciones destinadas a otros operarios.
                        if (!campos[2].equals(idOperario)) {
                            continue;
                        }

                        String tipo = campos[0];
                        String idSolicitud = campos[1];

                        System.out.println(TextoConsola.describir(registro.value()));

                        // Completa la consulta de disponibilidad correspondiente.
                        if (tipo.equals("LISTADO")) {
                            CompletableFuture<String> consulta = consultas.remove(idSolicitud);
                            if (consulta != null) consulta.complete(campos[3]);
                            continue;
                        }

                        // Una solicitud acaba cuando termina o es rechazada
                        if (tipo.equals("FINALIZADA")
                                || tipo.equals("RECHAZADA")) {

                            CompletableFuture<String> pendiente =
                                    pendientes.remove(idSolicitud);

                            if (pendiente != null) {
                                pendiente.complete(registro.value());
                            }
                        }
                    }

                    // Confirma los offsets una vez procesado el lote de mensajes.
                    if (!mensajes.isEmpty()) {
                        consumidor.commitSync();
                    }
                }

            } catch (Exception e) {
                System.err.println(
                        "Error al recibir notificaciones: " + e.getMessage()
                );
                consumidorPreparado.countDown();
            }
        });

        // El hilo de notificaciones no impide la finalización del programa.
        hilo.setDaemon(true);
        hilo.setName("Notificaciones-" + idOperario);
        hilo.start();
    }

    // Solicitamos un riego a CENTRAL a traves de Kafka

    /**
     * Envía una solicitud de riego a CENTRAL mediante Kafka.
     * Genera un identificador único y registra un CompletableFuture
     * para asociar la futura notificación con la solicitud enviada.
     */
    public CompletableFuture<String> solicitarRiego(
            String idEstacion, int duracion) throws Exception {

        if (idEstacion.isBlank() || duracion <= 0) {
            throw new IllegalArgumentException(
                    "Estacion o duracion incorrecta"
            );
        }

        String idSolicitud = "SOL-" +
                UUID.randomUUID().toString().substring(0, 8);

        String mensaje = "SOLICITAR#" + idSolicitud + "#"
                + idOperario + "#" + idEstacion + "#" + duracion;

        CompletableFuture<String> resultado =
                new CompletableFuture<>();

        pendientes.put(idSolicitud, resultado);

        try {
            productor.send(
                    new ProducerRecord<>(
                            "solicitudes-riego", idOperario, mensaje
                    )
            ).get(10, TimeUnit.SECONDS);

            System.out.println(TextoConsola.describir(mensaje));

        } catch (Exception e) {
            // Si falla el envío, se elimina la solicitud pendiente.
            pendientes.remove(idSolicitud);
            throw e;
        }

        return resultado;
    }

    // CONSULTAR#id#operario -> LISTADO#id#operario#estaciones disponibles

    /**
     * Consulta las estaciones disponibles a través de CENTRAL.
     * Publica una petición CONSULTAR en Kafka y espera hasta
     * 20 segundos para recibir la respuesta LISTADO correspondiente.
     */
    public void consultarEstaciones() throws Exception {
        String consultaId = "CON-" + UUID.randomUUID().toString().substring(0, 8);
        CompletableFuture<String> respuesta = new CompletableFuture<>();
        consultas.put(consultaId, respuesta);
        try {
            productor.send(new ProducerRecord<>("solicitudes-riego", idOperario,
                    "CONSULTAR#" + consultaId + "#" + idOperario)).get(10, TimeUnit.SECONDS);
            System.out.println("El operario " + idOperario + " ha consultado las estaciones disponibles. Resultado: " + respuesta.get(20, TimeUnit.SECONDS) + ".");
        } finally {
            // La consulta se retira tanto si finaliza como si produce un error.
            consultas.remove(consultaId);
        }
    }

    // Ejecutamos las solicitudes de un fichero secuencialmente

    /**
     * Lee y ejecuta las solicitudes de riego contenidas en un fichero.
     * Cada línea válida contiene el identificador de estación y la
     * duración, separados mediante '#'. Se ignoran las líneas vacías
     * y los comentarios.
     *
     * Las solicitudes se procesan secuencialmente, esperando su resultado
     * antes de continuar y aplicando una pausa de cuatro segundos
     * cuando quedan más solicitudes por procesar.
     */
    public void ejecutarFichero(String nombreFichero) throws Exception {

        List<String> lineas = Files.readAllLines(
                Path.of(nombreFichero)
        );

        for (int indice = 0; indice < lineas.size(); indice++) {
            String linea = lineas.get(indice);

            linea = linea.trim();

            if (linea.isEmpty() || linea.startsWith("#")) {
                continue;
            }

            String[] datos = linea.split("#", -1);

            if (datos.length != 2) {
                System.out.println("Se ha omitido una línea del fichero de riegos porque su formato es incorrecto: " + linea.replace("#", ", ") + ".");
                continue;
            }

            try {
                String estacion = datos[0].trim();
                int segundos = Integer.parseInt(datos[1].trim());

                CompletableFuture<String> resultado =
                        solicitarRiego(estacion, segundos);

                // Esperamos a que CENTRAL notifique el resultado final
                try {
                    String respuesta = resultado.get(
                            300, TimeUnit.SECONDS
                    );

                    System.out.println("Resultado recibido. " + TextoConsola.describir(respuesta));

                } catch (java.util.concurrent.TimeoutException e) {
                    // Se cancela la espera local si no llega respuesta a tiempo.
                    System.out.println("Se ha agotado el tiempo de espera del operario " + idOperario + " para la estación " + estacion + ".");
                    resultado.cancel(false);
                }
                // Solo esperar cuando quede otra solicitud valida por procesar.
                if (lineas.subList(indice + 1, lineas.size()).stream()
                        .anyMatch(s -> !s.isBlank() && !s.trim().startsWith("#"))) {
                    System.out.println("El operario " + idOperario + " esperará 4 segundos antes de la siguiente solicitud.");
                    Thread.sleep(4000);
                }

            } catch (NumberFormatException e) {
                System.out.println("La duración indicada en el fichero no es correcta: " + linea.replace("#", ", ") + ".");
            }
        }

        System.out.println("El fichero de solicitudes del operario " + idOperario + " se ha procesado.");
    }

    /**
     * Muestra el menú interactivo del operario.
     * Permite solicitar riegos, procesar un fichero de solicitudes,
     * consultar estaciones disponibles o finalizar la aplicación.
     */
    public void menu() {

        Scanner teclado = new Scanner(System.in);

        while (true) {

            System.out.println("\n=== WM_FO ===");
            System.out.println("1. Solicitar riego");
            System.out.println("2. Leer solicitudes de fichero");
            System.out.println("3. Consultar estaciones disponibles");
            System.out.println("0. Salir");
            System.out.print("Opcion: ");

            String opcion = teclado.nextLine().trim();

            try {
                switch (opcion) {

                    case "1":
                        System.out.print("ID de estacion: ");
                        String estacion = teclado.nextLine().trim();

                        System.out.print("Duracion (segundos): ");
                        int duracion = Integer.parseInt(
                                teclado.nextLine().trim()
                        );

                        solicitarRiego(estacion, duracion);
                        break;

                    case "2":
                        System.out.print(
                                "Ruta del fichero (ej. riegos.txt): "
                        );
                        String fichero = teclado.nextLine().trim();

                        ejecutarFichero(fichero);
                        break;

                    case "3":
                        consultarEstaciones();
                        break;

                    case "0":
                        // Libera el productor Kafka antes de salir del menú.
                        productor.close();
                        return;

                    default:
                        System.out.println("Opcion incorrecta.");
                }

            } catch (Exception e) {
                System.out.println("No se pudo completar la operación del operario " + idOperario + ": " + e.getMessage());
            }
        }
    }

    /**
     * Punto de entrada de la aplicación FO.
     * Comprueba los argumentos, inicia el consumidor de notificaciones
     * y espera a que esté preparado antes de mostrar el menú.
     */
    public static void main(String[] args) {

        if (args.length != 2) {
            System.out.println(
                    "Uso: WM_FO <broker:puerto> <idOperario>"
            );
            return;
        }

        String broker = args[0];
        String idOperario = args[1];

        WM_FO operario = new WM_FO(broker, idOperario);

        operario.escucharNotificaciones();

        try {
            // Evitamos enviar solicitudes antes de que Kafka escuche
            if (!operario.consumidorPreparado.await(
                    90, TimeUnit.SECONDS)) {
                System.out.println(
                        "No se pudo preparar la recepción de notificaciones Kafka."
                );
                operario.productor.close();
                return;
            }

            System.out.println("El operario " + idOperario + " se ha iniciado correctamente.");

            operario.menu();

        } catch (InterruptedException e) {
            // Conserva el estado de interrupción y libera el productor.
            Thread.currentThread().interrupt();
            operario.productor.close();
        }
    }
}
