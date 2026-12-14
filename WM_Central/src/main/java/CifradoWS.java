
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;

// Ciframos y desciframos mensajes asociados a una estacion y version de clave.
public final class CifradoWS {

    private static final String PREFIJO = "ENC2";
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;

    private static final SecureRandom ALEATORIO = new SecureRandom();

    private CifradoWS() {
    }

    // Generamos un mensaje cifrado utilizando la clave AES de la estacion.
    public static String cifrar(String estacion, int version, SecretKey clave, String mensaje) throws GeneralSecurityException {

        validarParametros(estacion, version, clave);

        if (mensaje == null) {
            throw new GeneralSecurityException("El mensaje no puede ser nulo");
        }

        // Cada cifrado utiliza un nonce aleatorio nuevo de 96 bits.
        byte[] nonce = new byte[NONCE_BYTES];
        ALEATORIO.nextBytes(nonce);

        Cipher cifrador = Cipher.getInstance("AES/GCM/NoPadding");

        cifrador.init(Cipher.ENCRYPT_MODE, clave, new GCMParameterSpec(TAG_BITS, nonce));

        // Autenticamos tambien la estacion y la version de la clave.
        cifrador.updateAAD(cabecera(estacion, version).getBytes(StandardCharsets.UTF_8));

        byte[] cifrado = cifrador.doFinal(mensaje.getBytes(StandardCharsets.UTF_8));

        return cabecera(estacion, version) + "|" + Base64.getEncoder().encodeToString(nonce) + "|" + Base64.getEncoder().encodeToString(cifrado);
    }

    // Recuperamos el mensaje y verificamos su autenticidad.
    public static String descifrar(String estacionEsperada, int versionEsperada, SecretKey clave, String trama) throws GeneralSecurityException {

        validarParametros(estacionEsperada, versionEsperada, clave);

        if (trama == null) {
            throw new GeneralSecurityException("La trama cifrada no puede ser nula");
        }

        String[] partes = trama.split("\\|", -1);

        if (partes.length != 5 || !PREFIJO.equals(partes[0])) {
            throw new GeneralSecurityException("Formato de mensaje cifrado incorrecto");
        }

        if (!estacionEsperada.equals(partes[1]) || !Integer.toString(versionEsperada).equals(partes[2])) {
            throw new GeneralSecurityException("La estacion o la version no coinciden");
        }

        try {
            byte[] nonce = Base64.getDecoder().decode(partes[3]);
            byte[] contenido = Base64.getDecoder().decode(partes[4]);

            if (nonce.length != NONCE_BYTES) {
                throw new GeneralSecurityException("Longitud del nonce incorrecta");
            }

            // El contenido debe incluir al menos la etiqueta GCM.
            if (contenido.length < TAG_BITS / 8) {
                throw new GeneralSecurityException("Contenido cifrado incompleto");
            }

            Cipher descifrador = Cipher.getInstance("AES/GCM/NoPadding");

            descifrador.init(Cipher.DECRYPT_MODE, clave, new GCMParameterSpec(TAG_BITS, nonce));

            descifrador.updateAAD(cabecera(estacionEsperada, versionEsperada).getBytes(StandardCharsets.UTF_8));

            byte[] resultado = descifrador.doFinal(contenido);

            return new String(resultado, StandardCharsets.UTF_8);

        } catch (IllegalArgumentException error) {
            throw new GeneralSecurityException("Codificacion Base64 incorrecta", error);
        }
    }

    private static String cabecera(String estacion, int version) {
        return PREFIJO + "|" + estacion + "|" + version;
    }

    private static void validarParametros(String estacion, int version, SecretKey clave) throws GeneralSecurityException {

        if (estacion == null || !estacion.matches("[A-Za-z0-9_-]{1,48}")) {
            throw new GeneralSecurityException("Identificador de estacion invalido");
        }

        if (version < 1) {
            throw new GeneralSecurityException("Version de clave invalida");
        }

        if (clave == null
                || clave.getEncoded() == null
                || clave.getEncoded().length != 32
                || !"AES".equalsIgnoreCase(clave.getAlgorithm())) {
            
            throw new GeneralSecurityException("Se necesita una clave AES de 256 bits");
        }
    }
}
