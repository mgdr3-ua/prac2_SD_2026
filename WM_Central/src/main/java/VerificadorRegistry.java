import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.regex.Pattern;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Verifica los tokens de las estaciones mediante WM_Registry.
 * La comunicacion utiliza HTTPS y valida el certificado del servidor.
 */
public final class VerificadorRegistry {

    private VerificadorRegistry() {
    }

    public static String verificar(String estacion, String credencial)            throws Exception {

        // Validar los identificadores antes de construir la solicitud.
        if (estacion == null || !estacion.matches("[A-Za-z0-9][A-Za-z0-9_-]{1,39}") || credencial == null || !credencial.matches("[A-Za-z0-9_-]{30,200}")) {
            return null;
        }

        String url = System.getenv("WM_REGISTRY_URL");
        String claveInterna = System.getenv("WM_REGISTRY_INTERNAL_KEY");
        String certificado = System.getenv("WM_REGISTRY_CERT_FILE");

        // Sin configuracion segura se rechaza la autenticacion.
        if (url == null || !url.startsWith("https://") || claveInterna == null || claveInterna.length() < 16 || certificado == null || certificado.isBlank()) {

            throw new IllegalStateException("La conexion segura con Registry no esta configurada");
        }

        // Cargar el certificado publico de Registry.
        CertificateFactory fabrica = CertificateFactory.getInstance("X.509");

        Certificate certificadoRegistry;

        try (InputStream entrada = Files.newInputStream(Path.of(certificado))) {

            certificadoRegistry = fabrica.generateCertificate(entrada);
        }

        // Crear un almacen de confianza limitado a Registry.
        KeyStore almacen = KeyStore.getInstance(KeyStore.getDefaultType());

        almacen.load(null, null);
        almacen.setCertificateEntry("registry", certificadoRegistry);

        TrustManagerFactory gestores = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());

        gestores.init(almacen);

        SSLContext contexto = SSLContext.getInstance("TLS");
        contexto.init(null, gestores.getTrustManagers(), null);

        HttpClient cliente = HttpClient.newBuilder()
                .sslContext(contexto)
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();

        // Endpoint realmente implementado por WM_Registry.
        String base = url.replaceAll("/+$", "");

        String cuerpo = "{\"estacion\":\"" + estacion + "\",\"credencial\":\"" + credencial + "\"}";

        HttpRequest solicitud = HttpRequest.newBuilder()
                .uri(URI.create(
                        base + "/api/autenticaciones/verificar"
                ))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + claveInterna)
                .POST(HttpRequest.BodyPublishers.ofString(
                        cuerpo, StandardCharsets.UTF_8
                ))
                .build();

        HttpResponse<String> respuesta = cliente.send(solicitud, HttpResponse.BodyHandlers.ofString());

        // Registry rechaza las credenciales invalidas.
        if (respuesta.statusCode() == 401 || respuesta.statusCode() == 404) {
            return null;
        }

        // No interpretar errores del servidor como autorizaciones.
        if (respuesta.statusCode() != 200) {
            throw new IllegalStateException("Registry devolvio HTTP " + respuesta.statusCode());
        }

        // Registry debe autorizar expresamente la estacion.
        boolean autorizado = Pattern.compile(
                "\"autorizado\"\\s*:\\s*true\\s*[,}]"
        ).matcher(respuesta.body()).find();

        if (!autorizado) {
            return null;
        }

        // Recuperamos la ubicacion devuelta por Registry.
        // Rechazamos cadenas escapadas o respuestas ambiguas
        // en lugar de interpretar incorrectamente el JSON.
        java.util.regex.Matcher ubicacionMatcher = Pattern.compile(
                "\"ubicacion\"\\s*:\\s*\"([^\"\\\\]*)\""
        ).matcher(respuesta.body());

        if (!ubicacionMatcher.find()) {
            return null;
        }

        String ubicacion = ubicacionMatcher.group(1).trim();

        // No aceptamos ubicaciones vacias ni duplicadas.
        if (ubicacion.isBlank() || ubicacion.length() > 100 || ubicacionMatcher.find()) {
            return null;
        }

        return ubicacion;
    }
}
