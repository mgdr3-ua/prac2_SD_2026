import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

// Verificamos las credenciales de las estaciones con WM_Registry.
public final class VerificadorRegistry {

    private VerificadorRegistry() {
    }

    public static boolean verificar(String estacion, String credencial) throws Exception {

        // Aplicamos las mismas reglas de identificacion que Registry.
        if (estacion == null ||
            !estacion.matches("[A-Za-z0-9][A-Za-z0-9_-]{1,39}") ||
            credencial == null ||
            !credencial.matches("[A-Za-z0-9_-]{30,200}")) {

            return false;
        }

        String url = System.getenv("WM_REGISTRY_URL");
        String claveInterna = System.getenv("WM_REGISTRY_INTERNAL_KEY");
        String certificado = System.getenv("WM_REGISTRY_CERT_FILE");

        // Sin configuracion segura no permitimos autenticar estaciones.
        if (url == null ||
            !url.startsWith("https://") ||
            claveInterna == null ||
            claveInterna.length() < 16 ||
            certificado == null ||
            certificado.isBlank()) {

            throw new IllegalStateException("La conexion segura con Registry no esta configurada");
        }

        // Cargamos el certificado publico de Registry.
        CertificateFactory fabrica = CertificateFactory.getInstance("X.509");

        Certificate certificadoRegistry;

        try (InputStream entrada =Files.newInputStream(Path.of(certificado))) {

            certificadoRegistry = fabrica.generateCertificate(entrada);
        }

        // Preparamos un almacen que confia en ese certificado.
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

        // Utilizamos el endpoint real implementado por Macarena.
        String base = url.replaceAll("/+$", "");

        HttpRequest solicitud = HttpRequest.newBuilder()
                .uri(URI.create(
                        base + "/api/stations/" + estacion + "/verify"
                ))
                .timeout(Duration.ofSeconds(5))
                .header("Authorization", "Bearer " + credencial)
                .header("X-Internal-Key", claveInterna)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();

        HttpResponse<String> respuesta = cliente.send(solicitud, HttpResponse.BodyHandlers.ofString());

        // Registry rechaza los tokens invalidos o caducados.
        if (respuesta.statusCode() == 401 ||
            respuesta.statusCode() == 404) {

            return false;
        }

        // Otros errores no deben convertirse en autorizaciones.
        if (respuesta.statusCode() != 200) {
            throw new IllegalStateException("Error verificando credenciales. HTTP " + respuesta.statusCode());
        }

        String json = respuesta.body();

        String id = leerTexto(json, "id");
        String caducidad = leerTexto(json, "expiresAt");

        boolean autorizado = Pattern.compile("\"valid\"\\s*:\\s*true(?:\\s*[,}])").matcher(json).find();

        if (!autorizado ||
            !estacion.equals(id) ||
            caducidad == null) {

            return false;
        }

        try {
            // Evitamos aceptar credenciales que ya han caducado.
            return Instant.parse(caducidad).isAfter(Instant.now());

        } catch (Exception error) {
            return false;
        }
    }

    // Leemos los campos de texto del formato actual de Registry.
    private static String leerTexto(String json, String clave) {

        Pattern patron = Pattern.compile("\"" + Pattern.quote(clave) + "\"\\s*:\\s*\"([^\"\\\\]*)\"");

        Matcher resultado = patron.matcher(json);

        if (!resultado.find()) {
            return null;
        }

        String valor = resultado.group(1);

        // Rechazamos campos duplicados en la respuesta.
        return resultado.find() ? null : valor;
    }
}
