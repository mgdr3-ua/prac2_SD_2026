import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Protocolo descriptivo de aplicación (sin #) para WS-Central.
 * Ejemplo: accion=ESTADO;estacion=WS-01;estado=DISPONIBLE
 * Cada campo se codifica con percent-encoding cuando contiene caracteres especiales.
 */
public final class ProtocoloV2 {
    private ProtocoloV2() {}
    private static String codificar(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }
    private static String decodificar(String s) {
        return URLDecoder.decode(s,StandardCharsets.UTF_8);
    }
    public static String desdeLegacy(String mensaje) {
        String[] x = mensaje.split("#",-1);
        if(x.length<2)throw new IllegalArgumentException("Mensaje antiguo incompleto");
        Map<String,String> p = new LinkedHashMap<>();
        p.put("accion",x[0]);
        switch (x[0]) {
            case "INICIAR" -> {exigir(x,5);p.put("solicitud",x[1]);p.put("estacion",x[2]);p.put("operario",x[3]);p.put("duracion_segundos",x[4]);}
            case "INICIADO" -> {exigir(x,4);p.put("solicitud",x[1]);p.put("estacion",x[2]);p.put("operario",x[3]);}
            case "PROGRESO" -> {exigir(x,6);p.put("solicitud",x[1]);p.put("estacion",x[2]);p.put("caudal",x[3]);p.put("volumen",x[4]);p.put("segundos",x[5]);}
            case "FINALIZADO" -> {exigir(x,7);p.put("solicitud",x[1]);p.put("estacion",x[2]);p.put("operario",x[3]);p.put("motivo",x[4]);p.put("segundos",x[5]);p.put("volumen",x[6]);}
            case "RECHAZADO" -> {exigir(x,4);p.put("solicitud",x[1]);p.put("estacion",x[2]);p.put("motivo",x[3]);}
            case "PARAR","BLOQUEAR","ACTIVAR","BLOQUEADA","ACTIVADA" -> {exigir(x,3);p.put("referencia",x[1]);p.put("estacion",x[2]);}
            case "ESTADO" -> {exigir(x,3);p.put("estacion",x[1]);p.put("estado",x[2]);}
            case "AVERIA" -> {exigir(x,3);p.put("estacion",x[1]);p.put("incidencia",x[2]);}
            case "SOLICITUD_RIEGO" -> {exigir(x,3);p.put("estacion",x[1]);p.put("operario",x[2]);}
            case "STATUS" -> {exigir(x,3);p.put("resultado",x[1]);p.put("descripcion",x[2]);}
            default -> throw new IllegalArgumentException("Acción no soportada en V2: "+x[0]);
        }
        StringBuilder b = new StringBuilder();
        for(var e:p.entrySet()) {
            if(b.length()>0)b.append(';');
            b.append(e.getKey()).append('=').append(codificar(e.getValue()));
        }
        return b.toString();
    }
    public static String aLegacy(String trama) {
        Map<String,String> p=new LinkedHashMap<>();
        for(String parte:trama.split(";",-1)) {
            int sep=parte.indexOf('=');
            if(sep<1)throw new IllegalArgumentException("Campo V2 inválido");
            String key=parte.substring(0,sep);
            if(!key.matches("[a-z_]+") || p.containsKey(key))
                throw new IllegalArgumentException("Campo V2 repetido o inválido");
            p.put(key,decodificar(parte.substring(sep+1)));
        }
        String accion=campo(p,"accion");
        return switch(accion) {
            case "INICIAR" -> unir(accion,campo(p,"solicitud"),campo(p,"estacion"),campo(p,"operario"),campo(p,"duracion_segundos"));
            case "INICIADO" -> unir(accion,campo(p,"solicitud"),campo(p,"estacion"),campo(p,"operario"));
            case "PROGRESO" -> unir(accion,campo(p,"solicitud"),campo(p,"estacion"),campo(p,"caudal"),campo(p,"volumen"),campo(p,"segundos"));
            case "FINALIZADO" -> unir(accion,campo(p,"solicitud"),campo(p,"estacion"),campo(p,"operario"),campo(p,"motivo"),campo(p,"segundos"),campo(p,"volumen"));
            case "RECHAZADO" -> unir(accion,campo(p,"solicitud"),campo(p,"estacion"),campo(p,"motivo"));
            case "PARAR","BLOQUEAR","ACTIVAR","BLOQUEADA","ACTIVADA" -> unir(accion,campo(p,"referencia"),campo(p,"estacion"));
            case "ESTADO" -> unir(accion,campo(p,"estacion"),campo(p,"estado"));
            case "AVERIA" -> unir(accion,campo(p,"estacion"),campo(p,"incidencia"));
            case "SOLICITUD_RIEGO" -> unir(accion,campo(p,"estacion"),campo(p,"operario"));
            case "STATUS" -> unir(accion,campo(p,"resultado"),campo(p,"descripcion"));
            default -> throw new IllegalArgumentException("Acción V2 no admitida: "+accion);
        };
    }
    private static void exigir(String[] partes,int n) {
        if(partes.length!=n)throw new IllegalArgumentException("Número de campos inválido");
    }
    private static String campo(Map<String,String> m,String key) {
        String val=m.get(key);
        if(val==null)throw new IllegalArgumentException("Falta campo "+key);
        return val;
    }
    private static String unir(String... valores) {return String.join("#",valores);}
}
