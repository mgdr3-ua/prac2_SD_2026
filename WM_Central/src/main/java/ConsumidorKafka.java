import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.sql.SQLException;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class ConsumidorKafka extends Thread {

    private final String direccionKafka;

    public ConsumidorKafka(String direccionKafka) {
        this.direccionKafka = direccionKafka;
    }

    @Override
    public void run() {

        Properties propiedades = new Properties();

        // Direccion del broker Kafka
        propiedades.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, direccionKafka);

        // Grupo de consumidores de CENTRAL
        propiedades.put(ConsumerConfig.GROUP_ID_CONFIG, "central-solicitudes");

        // Los mensajes se reciben como texto
        propiedades.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        propiedades.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Para esta primera prueba, leemos mensajes nuevos
        propiedades.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        try (KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(propiedades);
                ProductorKafka productor = new ProductorKafka(direccionKafka)){

            consumidor.subscribe(Collections.singletonList("solicitudes-riego"));

            while (!Thread.currentThread().isInterrupted()) {

                var mensajes = consumidor.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> mensaje : mensajes) {
                    String solicitud = mensaje.value();

                    System.out.println(TextoConsola.describir(solicitud));

                    // Separamos los campos utilizando el protocolo acordado.
                    String[] campos = solicitud.split("#", -1);

                    // CONSULTAR#idConsulta#idOperario: listado solicitado por WM_FO.
                    if (campos.length == 3 && campos[0].equals("CONSULTAR")) {
                        try {
                            String listado = BaseDatos.operarioRegistrado(campos[2])
                                    ? BaseDatos.listarDisponibles() : "OPERARIO_NO_REGISTRADO";
                            productor.notificarOperario(campos[2],
                                    "LISTADO#" + campos[1] + "#" + campos[2] + "#" + listado);
                        } catch (SQLException e) {
                            System.err.println("No se pudieron consultar las estaciones disponibles: " + e.getMessage());
                        }
                        continue;
                    }

                    // Una solicitud debe tener exactamente 5 campos.
                    if (campos.length != 5 || !campos[0].equals("SOLICITAR")) {
                        System.out.println("La Central ha recibido una solicitud con un formato incorrecto.");
                        
                        // Guardamos los mensajes que no tienen el formato esperado.
                        auditarSolicitud("DESCONOCIDO", "SOLICITUD_INVALIDA", "RECHAZADO", "Formato incorrecto en una solicitud recibida por Kafka");

                        continue;
                    }

                    String idSolicitud = campos[1];
                    String idOperario = campos[2];
                    String idEstacion = campos[3];

                    int duracion;

                    // Comprobamos que la duracion sea un numero positivo.
                    try {
                        duracion = Integer.parseInt(campos[4]);

                        if (duracion <= 0) {
                            System.out.println("La duración solicitada no es válida.");
                            
                            auditarSolicitud(idOperario, "VALIDACION_DURACION",
                                "RECHAZADO", "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", duracion no positiva: " + duracion);

                            continue;
                        }
                    } catch (NumberFormatException e) {
                        System.out.println("La duración solicitada no es válida.");
                        
                        auditarSolicitud(idOperario, "VALIDACION_DURACION",
                            "RECHAZADO", "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", duracion no numerica");

                        continue;
                    }

                    // Comprobamos que los identificadores no esten vacios.
                    if (idSolicitud.isBlank() || idOperario.isBlank() || idEstacion.isBlank()) {
                        System.out.println("No se puede procesar la solicitud: faltan identificadores de solicitud, operario o estación.");
                        
                        // Registramos las solicitudes que no incluyen todos los identificadores.
                        auditarSolicitud( idOperario.isBlank() ? "DESCONOCIDO" : idOperario,
                            "VALIDACION_IDENTIFICADORES", "RECHAZADO", "Faltan identificadores obligatorios en la solicitud");

                        continue;
                    }

                    // Informamos al operario de que hemos recibido su solicitud.
                    productor.notificarOperario(idOperario, "RECIBIDA#" + idSolicitud + "#" + idOperario + "#" + idEstacion);

                    // Indicamos que CENTRAL empieza a comprobar la solicitud.
                    productor.notificarOperario(idOperario,"VALIDANDO#" + idSolicitud + "#" + idOperario + "#" + idEstacion);
                    
                    // Consultamos SQLite para validar la solicitud.
                    try {
                        if (!BaseDatos.operarioRegistrado(idOperario)) {
                            System.out.println("La solicitud " + idSolicitud + " del operario " + idOperario + " para la estación " + idEstacion + " ha sido rechazada. Motivo: operario no registrado.");
                            
                            // Guardamos el rechazo cuando el operario no esta registrado.
                            auditarSolicitud(idOperario, "VALIDACION_OPERARIO", "RECHAZADO", 
                                "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", motivo: OPERARIO_INVALIDO");

                            String respuesta = "RECHAZADA#" + idSolicitud + "#" + idOperario + "#" + idEstacion + "#OPERARIO_INVALIDO";

                            productor.notificarOperario(idOperario, respuesta);
                            continue;
                        }

                        // Consultamos el estado real de la estacion.
                        String estado = BaseDatos.obtenerEstadoEstacion(idEstacion);

                        // Rechazamos nuevos riegos si existe una alerta climatica.
                        // El riego que ya este en marcha podra finalizar normalmente.
                        if (BaseDatos.tieneAlertaClimatica(idEstacion)) {

                            String respuesta = "RECHAZADA#" + idSolicitud + "#" + idOperario + "#" + idEstacion + "#BLOQUEADA";

                            productor.notificarOperario(idOperario, respuesta);

                            Auditoria.registrar(idOperario, null, "RIEGO_RECHAZADO_CLIMA",
                                    "RECHAZADO", "Solicitud " + idSolicitud + ", estacion " + idEstacion + ": alerta meteorologica activa");

                            System.out.println("Riego rechazado en " + idEstacion + " por alerta meteorologica.");

                            continue;
                        }

                        if (!"DISPONIBLE".equals(estado)) {

                            String motivo;

                            if (estado == null) {
                                motivo = "NO_REGISTRADA";
                            } else {
                                switch (estado) {
                                    case "FUERA_SERVICIO":
                                        motivo = "BLOQUEADA";
                                        break;
                                    case "REGANDO":
                                        motivo = "OCUPADA";
                                        break;
                                    case "FUGA":
                                        motivo = "FUGA";
                                        break;
                                    case "DESCONECTADA":
                                        motivo = "DESCONECTADA";
                                        break;
                                    default:
                                        motivo = "ERROR";
                                        break;
                                }
                            }

                            System.out.println("La solicitud " + idSolicitud + " del operario " + idOperario + " para la estación " + idEstacion + " ha sido rechazada. Motivo: " + TextoConsola.motivo(motivo) + ".");

                            // Registramos el motivo por el que la estacion no puede regar.
                            auditarSolicitud(idOperario, "VALIDACION_ESTACION", "RECHAZADO",
                                "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", motivo: " + motivo);

                            String respuesta = "RECHAZADA#" + idSolicitud + "#" + idOperario + "#" + idEstacion + "#" + motivo;

                            productor.notificarOperario(idOperario, respuesta);
                            continue;
                        }

                        System.out.println("La Central ha validado la solicitud " + idSolicitud + " del operario " + idOperario + " para la estación " + idEstacion + ". Duración: " + duracion + " segundos.");

                        // Enviamos al motor la orden de iniciar el riego.
                        String orden = "INICIAR#" + idSolicitud + "#" + idEstacion + "#" + idOperario + "#" + duracion;
                                                
                        // Intentamos reservar la estacion para esta solicitud
                        if (!SolicitudesActivas.guardar(idSolicitud, idOperario, idEstacion)) {

                            String motivo;

                            // Comprobamos por que no se ha podido guardar
                            if (SolicitudesActivas.obtenerOperario(idSolicitud) != null) {
                                motivo = "ERROR";
                                System.out.println("La solicitud " + idSolicitud + " del operario " + idOperario + " para la estación " + idEstacion + " está duplicada.");
                            } else {
                                motivo = "OCUPADA";
                                System.out.println("La estación " + idEstacion + " ya está ocupada. Solicitud rechazada: " + idSolicitud + ". Operario: " + idOperario + ".");
                            }

                            String notificacion = "RECHAZADA#" + idSolicitud + "#" + idOperario
                                    + "#" + idEstacion + "#" + motivo;

                            // Guardamos los conflictos al intentar reservar una estacion.
                            auditarSolicitud(idOperario, "RESERVA_ESTACION", "RECHAZADO",
                                "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", motivo: " + motivo);

                            productor.notificarOperario(idOperario, notificacion);
                            continue;
                        }

                        // Si es nueva, enviamos la orden al motor
                        productor.enviarOrdenEstacion(idEstacion, orden);
                   
                        // La solicitud ha pasado las validaciones y se ha enviado al Engine.
                        // Todavia no significa que el riego haya comenzado.
                        auditarSolicitud(idOperario, "SOLICITUD_RIEGO", "ORDEN_ENVIADA",
                            "Solicitud: " + idSolicitud + ", estacion: " + idEstacion + ", duracion: " + duracion + " segundos");

                    } catch (SQLException e) {
                        System.err.println("La Central no ha podido consultar la base de datos: " + e.getMessage());
                    }
                }
            }

        } catch (Exception e) {
            System.err.println("Error en consumidor Kafka: " + e.getMessage());
        }
    }

    // Guardamos los eventos relacionados con las solicitudes de riego.
    // Si hay un error en la auditoria, no interrumpimos la solicitud.
    private static void auditarSolicitud(String actor, String accion, String resultado, String descripcion) {

        try {
            Auditoria.registrar(
                actor,
                null,
                accion,
                resultado,
                descripcion
            );

        } catch (SQLException e) {
            System.err.println("No se pudo guardar la auditoria de la solicitud: " + e.getMessage());
        }
    }

}