import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;

import java.security.GeneralSecurityException;

// Comprobamos el cifrado sin necesitar Kafka ni Registry.
public class PruebaCifradoWS {

    public static void main(String[] args) throws Exception {

        KeyGenerator generador = KeyGenerator.getInstance("AES");
        generador.init(256);

        SecretKey claveWS02 = generador.generateKey();
        SecretKey claveIncorrecta = generador.generateKey();

        String mensajeOriginal = "INICIAR#TEST-CIFRADO#WS-02#60";

        String cifrado1 = CifradoWS.cifrar("WS-02", 1, claveWS02, mensajeOriginal);

        String cifrado2 = CifradoWS.cifrar("WS-02", 1, claveWS02, mensajeOriginal);

        // La estacion recupera exactamente el mensaje original.
        String recuperado = CifradoWS.descifrar("WS-02", 1, claveWS02, cifrado1);

        comprobar(mensajeOriginal.equals(recuperado), "Cifrado y descifrado correctos");

        // Dos cifrados iguales no deben reutilizar el mismo nonce.
        comprobar(!cifrado1.equals(cifrado2),"Nonces diferentes");

        // Una clave distinta no permite recuperar el mensaje.
        comprobarRechazo(
                () -> CifradoWS.descifrar("WS-02", 1, claveIncorrecta, cifrado1),"Clave incorrecta rechazada");

        // No aceptamos versiones distintas de la esperada.
        comprobarRechazo(
                () -> CifradoWS.descifrar("WS-02", 2, claveWS02, cifrado1), "Version incorrecta rechazada");

        // No aceptamos una estacion distinta de la esperada.
        comprobarRechazo(
                () -> CifradoWS.descifrar("WS-01", 1, claveWS02, cifrado1), "Identidad de estacion incorrecta rechazada");

        // Alteramos un byte del contenido cifrado.
        String[] partes = cifrado1.split("\\|", -1);

        byte[] contenido = java.util.Base64.getDecoder().decode(partes[4]);
        contenido[0] ^= 1;

        partes[4] = java.util.Base64.getEncoder().encodeToString(contenido);

        String manipulado = String.join("|", partes);

        comprobarRechazo(
                () -> CifradoWS.descifrar("WS-02", 1, claveWS02, manipulado), "Mensaje manipulado rechazado");

        System.out.println("TODAS LAS PRUEBAS SUPERADAS");
    }

    private static void comprobar(boolean condicion, String descripcion) {

        if (!condicion) {
            throw new AssertionError(descripcion);
        }

        System.out.println("OK - " + descripcion);
    }

    private static void comprobarRechazo(Operacion operacion, String descripcion) throws Exception {

        try {
            operacion.ejecutar();

            throw new AssertionError("Se ha aceptado una operacion insegura: " + descripcion);

        } catch (GeneralSecurityException esperado) {
            System.out.println("OK - " + descripcion);
        }
    }

    @FunctionalInterface
    private interface Operacion {
        void ejecutar() throws Exception;
    }
}
