import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class ConsumidorEventosKafka extends Thread {
    private final String direccionKafka;

    public ConsumidorEventosKafka(String direccionKafka) {
        this.direccionKafka = direccionKafka;
    }

    @Override
    public void run() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, direccionKafka);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "central-eventos");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(props);
             ProductorKafka productor = new ProductorKafka(direccionKafka)) {
            consumidor.subscribe(Collections.singletonList("eventos-estaciones"));
            while (!Thread.currentThread().isInterrupted()) {
                var mensajes = consumidor.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> mensaje : mensajes) {
                    String contenido = mensaje.value();
                    System.out.println(TextoConsola.describir(contenido));
                    String[] c = contenido.split("#", -1);
                    try {
                        if (c.length == 4 && c[0].equals("INICIADO")) {
                            String sol = c[1], est = c[2], op = c[3];
                            if (!SolicitudesActivas.esValida(sol, op, est)) {
                                System.out.println("Se ha ignorado un inicio de riego porque la solicitud " + sol + " del operario " + op + " para la estación " + est + " no es válida.");
                                continue;
                            }
                            SolicitudesActivas.actividad(sol, true);
                            // Si CENTRAL ya bloqueo la estacion, no volver a REGANDO.
                            boolean iniciada = BaseDatos.cambiarEstadoSi(est, "DISPONIBLE", "REGANDO");
                            if (iniciada || "REGANDO".equals(BaseDatos.obtenerEstadoEstacion(est))) {
                                BaseDatos.iniciarDatosRiego(est, op);
                                productor.notificarOperario(op, "ACEPTADA#" + sol + "#" + op + "#" + est);
                            } else {
                                System.out.println("La estación " + est + " no está disponible para iniciar la solicitud " + sol + " del operario " + op + ".");
                            }
                        } else if (c.length == 6 && c[0].equals("PROGRESO")) {
                            String sol = c[1], est = c[2];
                            String op = SolicitudesActivas.obtenerOperario(sol);
                            if (op != null && SolicitudesActivas.esValida(sol, op, est)
                                    && "REGANDO".equals(BaseDatos.obtenerEstadoEstacion(est))) {
                                SolicitudesActivas.actividad(sol, true);
                                BaseDatos.actualizarDatosRiego(est, Double.parseDouble(c[3]),
                                        Double.parseDouble(c[4]), Integer.parseInt(c[5]));
                                productor.notificarOperario(op, "PROGRESO#" + sol + "#" + op + "#" + est
                                        + "#" + c[3] + "#" + c[4] + "#" + c[5]);
                            }
                        } else if (c.length == 7 && c[0].equals("FINALIZADO")) {
                            String sol = c[1], est = c[2], op = c[3], motivo = c[4];
                            if (!SolicitudesActivas.esValida(sol, op, est)) {
                                System.out.println("Se ha ignorado la finalización de la solicitud " + sol + " del operario " + op + " para la estación " + est + " porque no es válida.");
                                continue;
                            }
                            // No sobrescribir bloqueos ni fugas previamente registradas.
                            if ("FUGA".equals(motivo)) {
                                BaseDatos.actualizarEstado(est, "FUGA");
                            } else if ("BLOQUEO".equals(motivo)) {
                                BaseDatos.bloquearEstacion(est);
                            } else {
                                BaseDatos.cambiarEstadoSi(est, "REGANDO", "DISPONIBLE");
                            }
                            productor.notificarOperario(op, "FINALIZADA#" + sol + "#" + op
                                    + "#" + est + "#" + motivo + "#" + c[5] + "#" + c[6]);
                            
                            // Registramos los datos definitivos recibidos del Engine
                            // antes de eliminar la solicitud y el riego activos.
                            try {
                                long duracion = Long.parseLong(c[5].trim());
                                double volumen = Double.parseDouble(c[6].trim());

                                boolean guardado = HistorialRiegos.registrar(
                                        sol,
                                        est,
                                        op,
                                        motivo,
                                        duracion,
                                        volumen
                                );

                                if (guardado) {
                                    System.out.println("Historial registrado para la solicitud " + sol);
                                } else {
                                    System.out.println("La solicitud " + sol + " ya figura en el historial.");
                                }

                            } catch (IllegalArgumentException | java.sql.SQLException e) {
                                System.err.println("No se pudo registrar el historial de " + sol + ": " + e.getMessage());
                            }

                            SolicitudesActivas.eliminar(sol);
                            BaseDatos.eliminarDatosRiego(est);
                            System.out.println("La Central ha registrado la finalización de la solicitud " + sol + " del operario " + op + " para la estación " + est + ". Motivo: " + TextoConsola.motivo(motivo) + ".");

                            // Guardamos la finalizacion del riego recibida desde Kafka.
                            // Registramos la solicitud, la estacion, el operario y el motivo.
                            Auditoria.registrar(est, null, "RIEGO_FINALIZADO",
                                "CORRECTO", "Solicitud: " + sol + ", operario: " + op + ", motivo: " + motivo);

                        } else if (c.length == 4 && c[0].equals("RECHAZADO")) {
                            // RECHAZADO#solicitud#estacion#motivo
                            String sol = c[1], est = c[2];
                            String op = SolicitudesActivas.obtenerOperario(sol);
                            if (op == null || !SolicitudesActivas.esValida(sol, op, est)) continue;
                            productor.notificarOperario(op, "RECHAZADA#" + sol + "#" + op + "#" + est + "#" + c[3]);
                            SolicitudesActivas.eliminar(sol);
                            BaseDatos.eliminarDatosRiego(est);

                            // Registramos cuando el Engine rechaza una solicitud de riego.
                            // Guardamos tambien el motivo para poder consultarlo despues.
                            Auditoria.registrar(est,null,"RIEGO_RECHAZADO",
                                "RECHAZADO", "Solicitud: " + sol + ", operario: " + op + ", motivo: " + c[3]);

                        } else if (c.length == 3 && (c[0].equals("BLOQUEADA") || c[0].equals("ACTIVADA"))) {
                            System.out.println(TextoConsola.describir(contenido));
                        } else {
                            System.out.println("La Central ha recibido un evento no reconocido. " + TextoConsola.describir(contenido));
                        }
                    } catch (Exception e) {
                        System.err.println("La Central no ha podido procesar el evento recibido: " + e.getMessage());
                    }
                }
                if (!mensajes.isEmpty()) consumidor.commitSync();
            }
        } catch (Exception e) {
            System.err.println("La Central no ha podido recibir eventos de Kafka: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
