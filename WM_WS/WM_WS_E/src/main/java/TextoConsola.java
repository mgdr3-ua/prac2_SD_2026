/**
 * Presentación legible de los mensajes existentes. No modifica el protocolo
 * de sockets ni de Kafka: solo transforma su texto para mostrarlo en consola.
 */
public final class TextoConsola {
    private TextoConsola() {}

    public static String describir(String mensaje) {
        if (mensaje == null) return "No se ha recibido ningún mensaje.";
        String[] c = mensaje.split("#", -1);
        switch (c[0]) {
            case "REGISTRO":
                if (c.length == 3) return "La estación " + c[1] + " solicita registrarse desde " + c[2] + ".";
                break;
            case "ESTADO":
                if (c.length == 3) return "La estación " + c[1] + " comunica su nuevo estado: " + estado(c[2]) + ".";
                break;
            case "AVERIA":
                if (c.length == 3) return "FUGA".equals(c[2])
                    ? "Se ha detectado una fuga en la estación " + c[1] + "."
                    : "RESUELTA".equals(c[2]) ? "Se ha resuelto la avería de la estación " + c[1] + "."
                    : "La estación " + c[1] + " comunica una avería: " + c[2] + ".";
                break;
            case "SOLICITUD_RIEGO":
                if (c.length == 3) return "El operario " + c[2] + " consulta si la estación " + c[1] + " está disponible.";
                break;
            case "STATUS":
                if (c.length == 3) return ("OK".equals(c[1]) ? "Operación correcta. " : "Operación rechazada. ") + c[2] + ".";
                break;
            case "SOLICITAR":
                if (c.length == 5) return "El operario " + c[2] + " ha enviado la solicitud " + c[1]
                    + " para regar la estación " + c[3] + " durante " + c[4] + " segundos.";
                break;
            case "CONSULTAR":
                if (c.length == 3) return "El operario " + c[2] + " solicita consultar las estaciones disponibles. Consulta: " + c[1] + ".";
                break;
            case "LISTADO":
                if (c.length == 4) return "Consulta " + c[1] + " del operario " + c[2]
                    + ". Estaciones disponibles: " + c[3] + ".";
                break;
            case "RECIBIDA":
                if (c.length == 4) return "La Central ha recibido la solicitud " + c[1] + " del operario " + c[2]
                    + " para la estación " + c[3] + ".";
                break;
            case "VALIDANDO":
                if (c.length == 4) return "La Central está validando la solicitud " + c[1] + " del operario " + c[2]
                    + " para la estación " + c[3] + ".";
                break;
            case "ACEPTADA":
                if (c.length == 4) return "La Central ha autorizado la solicitud " + c[1] + " del operario " + c[2]
                    + ". Estación " + c[3] + ".";
                break;
            case "RECHAZADA":
                if (c.length == 5) return "La solicitud " + c[1] + " del operario " + c[2]
                    + " para la estación " + c[3] + " ha sido rechazada. Motivo: " + motivo(c[4]) + ".";
                break;
            case "INICIAR":
                if (c.length == 5) return "La estación " + c[2] + " ha recibido la orden de iniciar la solicitud " + c[1]
                    + " del operario " + c[3] + " durante " + c[4] + " segundos.";
                break;
            case "INICIADO":
                if (c.length == 4) return "La estación " + c[2] + " ha comenzado a regar. Solicitud: " + c[1]
                    + ". Operario: " + c[3] + ".";
                break;
            case "PROGRESO":
                if (c.length == 6) return "La estación " + c[2] + " continúa regando. Solicitud: " + c[1]
                    + ". Tiempo transcurrido: " + c[5] + " segundos. Caudal: " + c[3]
                    + " L/min. Volumen acumulado: " + c[4] + " litros.";
                if (c.length == 7) return "La estación " + c[3] + " continúa regando. Solicitud: " + c[1]
                    + ". Operario: " + c[2] + ". Tiempo transcurrido: " + c[6]
                    + " segundos. Caudal: " + c[4] + " L/min. Volumen acumulado: " + c[5] + " litros.";
                break;
            case "FINALIZADO":
                if (c.length == 7) return "La estación " + c[2] + " ha finalizado el riego de la solicitud " + c[1]
                    + " del operario " + c[3] + ". Motivo: " + motivo(c[4]) + ". Duración: " + c[5]
                    + " segundos. Agua consumida: " + c[6] + " litros.";
                break;
            case "FINALIZADA":
                if (c.length == 7) return "La solicitud " + c[1] + " del operario " + c[2] + " ha finalizado en la estación " + c[3]
                    + ". Motivo: " + motivo(c[4]) + ". Duración: " + c[5] + " segundos. Agua consumida: " + c[6] + " litros.";
                break;
            case "RECHAZADO":
                if (c.length == 4) return "La estación " + c[2] + " ha rechazado la solicitud " + c[1]
                    + ". Motivo: " + motivo(c[3]) + ".";
                break;
            case "PARAR":
                if (c.length == 3) return "La estación " + c[2] + " ha recibido una orden de parada. Solicitud: " + c[1] + ".";
                break;
            case "BLOQUEAR":
                if (c.length == 3) return "La Central ha solicitado bloquear la estación " + c[2] + ". Orden: " + c[1] + ".";
                break;
            case "ACTIVAR":
                if (c.length == 3) return "La Central ha solicitado activar la estación " + c[2] + ". Orden: " + c[1] + ".";
                break;
            case "BLOQUEADA":
                if (c.length == 3) return "La estación " + c[2] + " confirma que ha quedado bloqueada. Orden: " + c[1] + ".";
                break;
            case "ACTIVADA":
                if (c.length == 3) return "La estación " + c[2] + " confirma que está activada. Orden: " + c[1] + ".";
                break;
            default:
                break;
        }
        // Mensajes no reconocidos: conservamos sus campos para diagnóstico,
        // evitando mostrar los separadores técnicos de la Release 1.
        return "Mensaje recibido: " + String.join(", ", c) + ".";
    }

    public static String estado(String codigo) {
        return switch (codigo) {
            case "DISPONIBLE" -> "Disponible";
            case "REGANDO" -> "Regando";
            case "FUGA" -> "Fuga detectada";
            case "FUERA_SERVICIO" -> "Fuera de servicio";
            case "DESCONECTADA" -> "Desconectada";
            default -> codigo.replace('_', ' ');
        };
    }

    public static String motivo(String codigo) {
        return switch (codigo) {
            case "TIEMPO" -> "Tiempo de riego completado";
            case "MANUAL" -> "Parada manual";
            case "FUGA" -> "Fuga detectada";
            case "BLOQUEO", "BLOQUEADA" -> "Estación bloqueada";
            case "OCUPADA" -> "Estación ocupada";
            case "NO_REGISTRADA" -> "Estación no registrada";
            case "OPERARIO_INVALIDO" -> "Operario no registrado";
            case "DESCONECTADA" -> "Estación desconectada";
            case "SIN_RESPUESTA" -> "Estación sin respuesta";
            case "ERROR" -> "Error en la solicitud";
            case "OPERARIO_NO_REGISTRADO" -> "Operario no registrado";
            default -> codigo.replace('_', ' ');
        };
    }
}
