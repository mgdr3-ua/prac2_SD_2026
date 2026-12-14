import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Base64;
import java.util.EnumSet;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/** Cliente HTTPS de Registry para Monitor. Sin trust-all ni desactivacion de hostname. */
public final class RegistryClient {
    private RegistryClient() {}
    public static boolean enabled() { return !System.getenv().getOrDefault("WM_REGISTRY_URL", "").isBlank(); }
    private static HttpClient client() throws Exception {
        String certFile = System.getenv().getOrDefault("WM_REGISTRY_CERT_FILE", "");
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3));
        if (!certFile.isBlank()) {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            Certificate cert;
            try (var in = Files.newInputStream(Path.of(certFile))) { cert = factory.generateCertificate(in); }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null,null); store.setCertificateEntry("registry",cert);
            TrustManagerFactory managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(store);
            SSLContext ctx = SSLContext.getInstance("TLS"); ctx.init(null,managers.getTrustManagers(),null);
            builder.sslContext(ctx);
        }
        return builder.build();
    }
    public static String ensureRegistered(String id,String location) throws Exception {
        String base = System.getenv().getOrDefault("WM_REGISTRY_URL", "").replaceAll("/+$", "");
        if (!base.startsWith("https://")) throw new IllegalArgumentException("WM_REGISTRY_URL debe usar HTTPS");
        String fileName = System.getenv().getOrDefault("WM_REGISTRY_TOKEN_FILE", "./data/registry-"+id+".token");
        Path tokenFile = Path.of(fileName);
        HttpClient http = client();
        if (Files.exists(tokenFile)) {
            String token = Files.readString(tokenFile,StandardCharsets.UTF_8).trim();
            if (!token.isBlank()) {
                HttpRequest check = HttpRequest.newBuilder(URI.create(base+"/api/stations/"+id))
                        .timeout(Duration.ofSeconds(4)).header("Authorization","Bearer "+token).GET().build();
                HttpResponse<String> reply = http.send(check,HttpResponse.BodyHandlers.ofString());
                if (reply.statusCode()==200) { System.out.println("Registry: credenciales existentes validas para "+id); return token; }
                throw new IOException("Registry: token almacenado invalido/caducado (HTTP "+reply.statusCode()+"). Requiere baja/reemision autorizada; no se omite autenticacion.");
            }
        }
        String enroll = System.getenv().getOrDefault("WM_REGISTRY_ENROLL_KEY", "");
        if (enroll.length()<16) throw new IllegalArgumentException("Falta WM_REGISTRY_ENROLL_KEY para el alta segura");
        String payload = "{\"id\":"+quote(id)+",\"location\":"+quote(location)+"}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(base+"/api/stations"))
                .timeout(Duration.ofSeconds(5)).header("X-Enrollment-Key",enroll)
                .header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString(payload)).build();
        HttpResponse<String> response = http.send(req,HttpResponse.BodyHandlers.ofString());
        if (response.statusCode()!=201) throw new IOException("Registry rechazo alta de "+id+" (HTTP "+response.statusCode()+"): "+response.body());
        // El JSON se valida con expresion acotada al token que devuelve Registry (base64url).
        var matcher = java.util.regex.Pattern.compile("\"token\"\\s*:\\s*\"([A-Za-z0-9_-]{30,})\"").matcher(response.body());
        if (!matcher.find()) throw new IOException("Registry no ha devuelto un token valido");
        String token = matcher.group(1);
        Path parent = tokenFile.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path tmp = Files.createTempFile(parent,"wm-token-",".tmp");
        try {
            try { Files.setPosixFilePermissions(tmp,EnumSet.of(PosixFilePermission.OWNER_READ,PosixFilePermission.OWNER_WRITE)); }
            catch (UnsupportedOperationException ignored) {}
            Files.writeString(tmp,token+"\n",StandardCharsets.UTF_8);
            Files.move(tmp,tokenFile,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
        System.out.println("Registry: alta segura y token almacenado para "+id+" (token no mostrado)");
        return token;
    }
    /** Renovación explícita de credencial, con token vigente o clave administrativa autorizada. */
    public static String renew(String id) throws Exception {
        String base=System.getenv().getOrDefault("WM_REGISTRY_URL", "").replaceAll("/+$", "");
        if(!base.startsWith("https://"))throw new IOException("Registry debe usar HTTPS");
        Path tokenFile=Path.of(System.getenv().getOrDefault("WM_REGISTRY_TOKEN_FILE","./data/registry-"+id+".token"));
        String old=Files.exists(tokenFile)?Files.readString(tokenFile,StandardCharsets.UTF_8).trim():"";
        String admin=System.getenv().getOrDefault("WM_REGISTRY_ADMIN_KEY", "");
        HttpRequest.Builder request=HttpRequest.newBuilder(URI.create(base+"/api/stations/"+id+"/renew"))
                .timeout(Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.noBody());
        if(!old.isBlank())request.header("Authorization","Bearer "+old);
        if(!admin.isBlank())request.header("X-Admin-Key",admin);
        HttpResponse<String> reply=client().send(request.build(),HttpResponse.BodyHandlers.ofString());
        if(reply.statusCode()!=200)throw new IOException("Registry denego renovacion (HTTP "+reply.statusCode()+")");
        var match=java.util.regex.Pattern.compile("\"token\"\\s*:\\s*\"([A-Za-z0-9_-]{30,})\"").matcher(reply.body());
        if(!match.find())throw new IOException("Registry no devolvio token valido");
        String fresh=match.group(1);
        Path parent=tokenFile.toAbsolutePath().getParent();Files.createDirectories(parent);
        Path temp=Files.createTempFile(parent,"wm-renew-",".tmp");
        try {
            try{Files.setPosixFilePermissions(temp,EnumSet.of(PosixFilePermission.OWNER_READ,PosixFilePermission.OWNER_WRITE));}
            catch(UnsupportedOperationException ignored){}
            Files.writeString(temp,fresh+"\n",StandardCharsets.UTF_8);
            Files.move(temp,tokenFile,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        }finally{Files.deleteIfExists(temp);}
        System.out.println("Registry: credencial de "+id+" renovada y guardada sin mostrar secretos");
        return fresh;
    }
    private static String quote(String s) {
        return "\""+s.replace("\\","\\\\").replace("\"","\\\"").replace("\n"," ").replace("\r"," ")+"\"";
    }
}
