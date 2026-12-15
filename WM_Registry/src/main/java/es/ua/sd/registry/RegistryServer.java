package es.ua.sd.registry;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.Executors;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/** Registry REST protegido por HTTPS, credenciales de enrolamiento y tokens caducables. */
public final class RegistryServer {
    private final StationStore store;
    private final String enrollmentKey, internalKey, adminKey;
    private RegistryServer(StationStore store, String enrollmentKey, String internalKey, String adminKey) {
        this.store = store; this.enrollmentKey = enrollmentKey; this.internalKey = internalKey; this.adminKey = adminKey;
    }
    public static void main(String[] args) throws Exception {
        String ksPath = env("WM_REGISTRY_KEYSTORE", "./config/registry.p12");
        String password = required("WM_REGISTRY_KEYSTORE_PASSWORD");
        if (password.startsWith("CAMBIAR") || password.length() < 8) throw new IllegalArgumentException("Configurar una contrasena de keystore real de 8+ caracteres");
        String enroll = strong("WM_REGISTRY_ENROLL_KEY");
        String internal = strong("WM_REGISTRY_INTERNAL_KEY");
        String admin = System.getenv().getOrDefault("WM_REGISTRY_ADMIN_KEY", "");
        if (!admin.isEmpty() && (admin.length() < 16 || admin.startsWith("CAMBIAR"))) throw new IllegalArgumentException("WM_REGISTRY_ADMIN_KEY debe ser una clave segura");
        int port = Integer.parseInt(env("WM_REGISTRY_PORT", "8443"));
        long ttl = Long.parseLong(env("WM_REGISTRY_TOKEN_TTL_SECONDS", "86400"));
        if (ttl < 1) throw new IllegalArgumentException("El TTL debe ser positivo");
        StationStore store = new StationStore(Path.of(env("WM_REGISTRY_DATA", "./data/registry.properties")), ttl);
        SSLContext ssl = sslContext(ksPath, password);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("0.0.0.0", port), 32);
        server.setHttpsConfigurator(new HttpsConfigurator(ssl));
        RegistryServer app = new RegistryServer(store, enroll, internal, admin);
        server.createContext("/", app::handle);
        server.setExecutor(Executors.newFixedThreadPool(8));
        server.start();
        System.out.println("WM_Registry HTTPS listo en el puerto " + port + " (tokens TTL " + ttl + "s)");
    }
    private static SSLContext sslContext(String file, String password) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream is = java.nio.file.Files.newInputStream(Path.of(file))) { ks.load(is, password.toCharArray()); }
        KeyManagerFactory km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        km.init(ks, password.toCharArray());
        TrustManagerFactory tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tm.init(ks);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(km.getKeyManagers(), tm.getTrustManagers(), null);
        return context;
    }
    private void handle(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod(); String path = ex.getRequestURI().getPath();
            if (path.equals("/health") && method.equals("GET")) { send(ex, 200, Json.object("status", "UP")); return; }
            // Contrato interno acordado: CENTRAL valida el token mediante HTTPS y un secreto diferente.
            if (path.equals("/api/autenticaciones/verificar") && method.equals("POST")) {
                if (!validSecret(bearer(ex), internalKey)) {
                    send(ex, 401, Json.object("autorizado", false)); return;
                }
                Map<String,String> request = Json.strings(readBody(ex));
                String id = request.getOrDefault("estacion", "");
                String credential = request.getOrDefault("credencial", "");
                if (!validId(id) || !store.authenticate(id, credential)) {
                    log(ex, "AUTENTICACION_FALLIDA", validId(id) ? id : "INVALIDA");
                    send(ex, 401, Json.object("autorizado", false)); return;
                }
                StationStore.Station station = store.get(id);
                log(ex, "AUTENTICACION_OK", id);
                send(ex, 200, Json.object("autorizado", true, "ubicacion", station.location()));
                return;
            }
            if (path.equals("/api/stations") && method.equals("POST")) {
                if (!validSecret(ex.getRequestHeaders().getFirst("X-Enrollment-Key"), enrollmentKey)) {
                    send(ex, 401, error("Credencial de alta incorrecta")); return;
                }
                Map<String,String> body = Json.strings(readBody(ex));
                String id = body.getOrDefault("id", "").trim();
                String location = body.getOrDefault("location", "").trim();
                if (!validId(id) || !validLocation(location)) { send(ex, 400, error("id o location invalidos")); return; }
                try {
                    StationStore.Registration r = store.register(id, location);
                    log(ex, "ALTA", id);
                    send(ex, 201, Json.object("id", id, "location", location, "token", r.token(),
                            "expiresAt", Instant.ofEpochSecond(r.station().expiry()).toString()));
                } catch (IllegalStateException conflict) { send(ex, 409, error("Estacion ya registrada")); }
                return;
            }
            if (path.startsWith("/api/stations/")) {
                String rest = path.substring("/api/stations/".length());
                if (rest.endsWith("/verify") && method.equals("POST")) {
                    String id = rest.substring(0, rest.length() - "/verify".length());
                    if (!validId(id)) { send(ex, 400, error("Identificador invalido")); return; }
                    if (!validSecret(ex.getRequestHeaders().getFirst("X-Internal-Key"), internalKey)) {
                        send(ex, 401, error("Servicio no autorizado")); return;
                    }
                    if (!store.authenticate(id, bearer(ex))) {
                        log(ex, "AUTENTICACION_FALLIDA", id);
                        send(ex, 401, Json.object("valid", false)); return;
                    }
                    StationStore.Station s = store.get(id);
                    log(ex, "AUTENTICACION_OK", id);
                    send(ex, 200, Json.object("valid", true, "id", id, "location", s.location(),
                            "expiresAt", Instant.ofEpochSecond(s.expiry()).toString()));
                    return;
                }
                if (rest.endsWith("/renew") && method.equals("POST")) {
                    String id = rest.substring(0,rest.length()-"/renew".length());
                    if (!validId(id)) { send(ex, 400, error("Identificador invalido")); return; }
                    if (!store.authenticate(id,bearer(ex)) && !validSecret(ex.getRequestHeaders().getFirst("X-Admin-Key"),adminKey)) {
                        send(ex, 401, error("Token invalido/caducado; se precisa renovacion autorizada")); return;
                    }
                    StationStore.Registration fresh=store.renew(id);
                    log(ex,"TOKEN_RENOVADO",id);
                    send(ex,200,Json.object("id",id,"token",fresh.token(),"expiresAt",Instant.ofEpochSecond(fresh.station().expiry()).toString()));
                    return;
                }
                if (!validId(rest) || rest.contains("/")) { send(ex, 404, error("Ruta desconocida")); return; }
                StationStore.Station s = store.get(rest);
                if (s == null) { send(ex, 404, error("Estacion no registrada")); return; }
                if (!store.authenticate(rest, bearer(ex)) && !validSecret(ex.getRequestHeaders().getFirst("X-Admin-Key"), adminKey)) {
                    send(ex, 401, error("Credenciales invalidas o caducadas")); return;
                }
                if (method.equals("GET")) {
                    send(ex, 200, Json.object("id", s.id(), "location", s.location(), "registered", true,
                            "expiresAt", Instant.ofEpochSecond(s.expiry()).toString())); return;
                }
                if (method.equals("DELETE")) {
                    store.delete(rest); log(ex, "BAJA", rest); send(ex, 200, Json.object("id", rest, "deleted", true)); return;
                }
                send(ex, 405, error("Metodo no permitido")); return;
            }
            send(ex, 404, error("Ruta desconocida"));
        } catch (IllegalArgumentException exBad) { send(ex, 400, error(exBad.getMessage())); }
          catch (Exception problem) { System.err.println("Registry ERROR: " + problem); send(ex, 500, error("Error interno")); }
        finally { ex.close(); }
    }
    private static String bearer(HttpExchange ex) {
        String a = ex.getRequestHeaders().getFirst("Authorization");
        return a != null && a.startsWith("Bearer ") ? a.substring(7).trim() : "";
    }
    private static String readBody(HttpExchange ex) throws IOException {
        byte[] body = ex.getRequestBody().readNBytes(4097);
        if (body.length > 4096) throw new IllegalArgumentException("Cuerpo demasiado grande");
        return new String(body, StandardCharsets.UTF_8);
    }
    private static boolean validId(String id) { return id.matches("[A-Za-z0-9][A-Za-z0-9_-]{1,39}"); }
    private static boolean validLocation(String s) { return !s.isBlank() && s.length() <= 100 && !s.contains("|") && !s.contains("#") && !s.contains("\n") && !s.contains("\r"); }
    private static boolean validSecret(String supplied, String expected) {
        return !expected.isBlank() && supplied != null && MessageDigest.isEqual(supplied.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
    }
    private static String error(String e) { return Json.object("error", e); }
    private static void send(HttpExchange ex, int code, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        Headers h = ex.getResponseHeaders(); h.set("Content-Type", "application/json; charset=utf-8"); h.set("Cache-Control", "no-store");
        ex.sendResponseHeaders(code, body.length);
        try (OutputStream o = ex.getResponseBody()) { o.write(body); }
    }
    private static String env(String k,String d) { return System.getenv().getOrDefault(k,d); }
    private static String required(String k) { String v = System.getenv(k); if (v == null || v.isBlank()) throw new IllegalArgumentException("Falta variable " + k); return v; }
    private static String strong(String k) { String v = required(k); if (v.length() < 16 || v.startsWith("CAMBIAR")) throw new IllegalArgumentException(k + " requiere un secreto REAL de 16 caracteres como minimo"); return v; }
    private static void log(HttpExchange ex,String event,String station) { System.out.println("AUDIT time=" + Instant.now() + " ip=" + ex.getRemoteAddress().getAddress().getHostAddress() + " action=" + event + " station=" + station); }
}
