import javax.crypto.KeyGenerator;
import java.nio.file.*;
import java.util.Base64;
/** Contrato ENC2 exacto CENTRAL (Monica) <-> Engine (Macarena). */
public class PruebaInteroperabilidadR2 {
    public static void main(String[] args) throws Exception {
        var generator=KeyGenerator.getInstance("AES");generator.init(256);
        var key=generator.generateKey();
        var security=new SeguridadWS("WS-01");
        security.instalar(1,Base64.getEncoder().encodeToString(key.getEncoded()));
        String order="INICIAR#SOL-123#WS-01#OP-01#10";
        String enc=CifradoWS.cifrar("WS-01",1,key,ProtocoloV2.desdeLegacy(order));
        if(!order.equals(security.descifrar(enc,"WS-01")))throw new AssertionError("Orden cifrada incompatible");
        try{security.descifrar(enc,"WS-01");throw new AssertionError("Replay aceptado");}
        catch(java.security.GeneralSecurityException expected){}
        String event="FINALIZADO#SOL-123#WS-01#OP-01#TIEMPO#10#2.00";
        String received=security.cifrar(event);
        String decrypted=ProtocoloV2.aLegacy(CifradoWS.descifrar("WS-01",1,key,received));
        if(!event.equals(decrypted))throw new AssertionError("Evento cifrado incompatible");
        String altered=received.substring(0,received.length()-2)+"AA";
        try{CifradoWS.descifrar("WS-01",1,key,altered);throw new AssertionError("Alteracion aceptada");}
        catch(java.security.GeneralSecurityException expected){}
        try{CifradoWS.descifrar("WS-01",2,key,received);throw new AssertionError("Version antigua aceptada");}
        catch(java.security.GeneralSecurityException expected){}
        System.out.println("OK: ENC2/AES-GCM bidireccional, anti-replay, alteracion y version");
    }
}
