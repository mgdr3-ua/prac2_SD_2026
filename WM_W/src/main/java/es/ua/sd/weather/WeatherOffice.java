package es.ua.sd.weather;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** WM_W: sondea OpenWeather, publica cambios meteorologicos y permite modificar las ciudades en caliente. */
public final class WeatherOffice {
    private final StationCities stations;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final HttpClient centralHttp;
    private final String openWeatherBase, apiKey, centralUrl, centralKey, adminKey;
    private final Map<String,Sample> samples = new ConcurrentHashMap<>();
    private final Map<String,Delivered> delivered = new ConcurrentHashMap<>();
    private final Map<String,AtomicBoolean> busy = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final java.util.concurrent.ExecutorService workers = Executors.newFixedThreadPool(4);
    private record Sample(String city, Double temperatureC, String condition, boolean alert, String reason, String time, String error) {}
    private record Delivered(String city, boolean alert) {}
    private WeatherOffice(StationCities cities) {
        this.stations = cities;
        centralHttp = centralClient();
        apiKey = env("OPENWEATHER_API_KEY", "");
        openWeatherBase = env("WM_WEATHER_API_URL", "https://api.openweathermap.org/data/2.5/weather");
        centralUrl = env("WM_WEATHER_CENTRAL_URL", "http://localhost:8080");
        centralKey = env("WM_WEATHER_API_TOKEN", env("WM_WEATHER_CENTRAL_KEY", ""));
        adminKey = env("WM_WEATHER_ADMIN_KEY", "");
    }
    public static void main(String[] args) throws Exception {
        String defaults = env("WM_WEATHER_STATIONS", "WS-01=Alicante,ES;WS-02=Elche,ES");
        WeatherOffice app = new WeatherOffice(new StationCities(Path.of(env("WM_WEATHER_DATA", "./data/weather-stations.properties")), defaults));
        int port = Integer.parseInt(env("WM_WEATHER_ADMIN_PORT", "8082"));
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 16);
        server.createContext("/", app::handleAdmin);
        server.setExecutor(Executors.newFixedThreadPool(4));
        server.start();
        app.scheduler.scheduleAtFixedRate(app::schedulePolls, 0, 4, TimeUnit.SECONDS);
        System.out.println("WM_W iniciado. Consulta cada 4s. Administracion HTTP puerto " + port);
        if (app.apiKey.isBlank() || app.apiKey.startsWith("INSERTAR_API_KEY")) System.err.println("AVISO: falta OPENWEATHER_API_KEY real: no se realizan consultas hasta configurarla.");
        if (System.console() != null || "true".equalsIgnoreCase(env("WM_WEATHER_MENU", "false"))) app.menu();
    }
    private void schedulePolls() {
        try {
            for (Map.Entry<String,String> s : stations.snapshot().entrySet()) {
                AtomicBoolean lock = busy.computeIfAbsent(s.getKey(), k -> new AtomicBoolean());
                if (lock.compareAndSet(false,true)) workers.execute(() -> {
                    try { pollOne(s.getKey(),s.getValue()); }
                    finally { lock.set(false); }
                });
            }
        } catch (Exception ex) { System.err.println("WM_W error programador: " + ex.getMessage()); }
    }
    private void pollOne(String id, String city) {
        if (apiKey.isBlank() || apiKey.startsWith("INSERTAR_API_KEY")) return;
        try {
            String url = openWeatherBase + (openWeatherBase.contains("?") ? "&" : "?") +
                    "q=" + URLEncoder.encode(city,StandardCharsets.UTF_8) + "&appid=" +
                    URLEncoder.encode(apiKey,StandardCharsets.UTF_8) + "&units=metric";
            HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build();
            HttpResponse<String> rsp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (rsp.statusCode() != 200) throw new IOException("OpenWeather HTTP " + rsp.statusCode());
            Map<String,Object> root = Json.object(rsp.body());
            double temperature = ((Number)Json.map(root.get("main")).get("temp")).doubleValue();
            if (!Double.isFinite(temperature)) throw new IOException("Temperatura no valida");
            Object weather = root.get("weather");
            if (!(weather instanceof List<?> list) || list.isEmpty()) throw new IOException("Falta weather[]");
            Map<String,Object> condition = Json.map(list.get(0));
            int code = ((Number)condition.get("id")).intValue();
            String summary = String.valueOf(condition.getOrDefault("main", "Unknown"));
            boolean rain = (code >= 200 && code < 700); // Tormenta, llovizna, lluvia y nieve.
            boolean alert = temperature < 0 || rain;
            String reason = temperature < 0 ? "HELADA" : rain ? "PRECIPITACION" : "NORMAL";
            // Si la ciudad cambia durante una consulta, descartar la respuesta antigua.
            if (!city.equals(stations.get(id))) return;
            Sample sample = new Sample(city,temperature,summary,alert,reason,Instant.now().toString(),null);
            samples.put(id,sample);
            // Reconciliacion en cada ciclo: temperatura visible siempre actualizada,
            // restablecimiento tras reinicios de API_Central sin nuevas transiciones.
            if (sendAlert(id,sample)) delivered.put(id,new Delivered(city,alert));
        } catch (Exception ex) {
            String error = ex.getClass().getSimpleName() + ": " + ex.getMessage();
            samples.put(id,new Sample(city,null,"DESCONOCIDO",false,"SIN_DATOS",Instant.now().toString(),error));
            System.err.println("WM_W: no se pudo consultar " + id + " (" + city + "): " + error);
            // NO declarar tiempo bueno si falla OpenWeather. Mantener el ultimo estado comunicado.
        }
    }
    private boolean sendAlert(String id,Sample s) {
        if (centralKey.isBlank()) { System.err.println("WM_W: falta WM_WEATHER_API_TOKEN para notificar a API_Central"); return false; }
        Map<String,Object> body = new HashMap<>();
        body.put("ciudad",s.city()); body.put("temperatura",s.temperatureC());
        body.put("lluvia", "PRECIPITACION".equals(s.reason()));
        body.put("alerta",s.alert());
        body.put("motivo",s.alert() ? s.reason() : "");
        try {
            String url = centralUrl.replaceAll("/+$", "") + "/api/estaciones/" +
                    URLEncoder.encode(id, StandardCharsets.UTF_8) + "/alerta-clima";
            HttpRequest r = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3))
                    .header("Content-Type","application/json").header("Authorization","Bearer "+centralKey)
                    .PUT(HttpRequest.BodyPublishers.ofString(Json.stringify(body), StandardCharsets.UTF_8)).build();
            HttpResponse<String> result = centralHttp.send(r,HttpResponse.BodyHandlers.ofString());
            if (result.statusCode() < 200 || result.statusCode() >= 300) throw new IOException("API_Central HTTP " + result.statusCode());
            System.out.printf("WM_W: notificado %s ciudad=%s alerta=%s motivo=%s temp=%.1f%n",id,s.city(),s.alert(),s.reason(),s.temperatureC());
            return true;
        } catch (Exception e) { System.err.println("WM_W: API_Central no responde, se reintentara: " + e.getMessage()); return false; }
    }
    private void handleAdmin(HttpExchange ex) throws IOException {
        try {
            String p = ex.getRequestURI().getPath(), method = ex.getRequestMethod();
            if (p.equals("/health") && method.equals("GET")) { send(ex,200,Json.stringify(Map.of("status","UP"))); return; }
            if (p.equals("/api/weather/stations") && method.equals("GET")) { send(ex,200,Json.stringify(stations.snapshot())); return; }
            if (p.equals("/api/weather/status") && method.equals("GET")) {
                Map<String,Object> result = new HashMap<>();
                for (Map.Entry<String,Sample> e : samples.entrySet()) {
                    Sample s = e.getValue();
                    Map<String,Object> row = new HashMap<>(); row.put("city",s.city()); row.put("temperatureC",s.temperatureC());
                    row.put("condition",s.condition()); row.put("alert",s.alert()); row.put("reason",s.reason()); row.put("time",s.time()); row.put("error",s.error());
                    result.put(e.getKey(),row);
                }
                send(ex,200,Json.stringify(result)); return;
            }
            if (p.startsWith("/api/weather/stations/")) {
                String id = p.substring("/api/weather/stations/".length());
                if (!StationCities.validId(id)) { send(ex,400,Json.stringify(Map.of("error","ID invalida"))); return; }
                if (!validAdmin(ex)) { send(ex,401,Json.stringify(Map.of("error","Clave administrativa invalida"))); return; }
                if (method.equals("PUT")) {
                    byte[] bytes = ex.getRequestBody().readNBytes(4097);
                    if (bytes.length > 4096) { send(ex,413,Json.stringify(Map.of("error","Cuerpo demasiado grande"))); return; }
                    Map<String,Object> body = Json.object(new String(bytes,StandardCharsets.UTF_8));
                    String city = body.get("city") instanceof String str ? str.trim() : "";
                    if (!StationCities.validCity(city)) { send(ex,400,Json.stringify(Map.of("error","Ciudad invalida"))); return; }
                    stations.put(id,city); delivered.remove(id); samples.remove(id);
                    schedulePolls();
                    send(ex,200,Json.stringify(Map.of("stationId",id,"city",city,"updated",true))); return;
                }
                if (method.equals("DELETE")) {
                    stations.remove(id); delivered.remove(id); samples.remove(id);
                    send(ex,200,Json.stringify(Map.of("stationId",id,"deleted",true))); return;
                }
                send(ex,405,Json.stringify(Map.of("error","Metodo no permitido"))); return;
            }
            send(ex,404,Json.stringify(Map.of("error","Ruta desconocida")));
        } catch (IllegalArgumentException exBad) { send(ex,400,Json.stringify(Map.of("error",exBad.getMessage()))); }
          catch (Exception problem) { System.err.println("WM_W REST error: " + problem); send(ex,500,Json.stringify(Map.of("error","Error interno"))); }
        finally { ex.close(); }
    }
    private boolean validAdmin(HttpExchange ex) {
        String given = ex.getRequestHeaders().getFirst("X-WM-Admin-Key");
        return !adminKey.isBlank() && given != null && MessageDigest.isEqual(given.getBytes(StandardCharsets.UTF_8),adminKey.getBytes(StandardCharsets.UTF_8));
    }
    private static void send(HttpExchange ex,int code,String json) throws IOException {
        byte[] bytes=json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control","no-store");
        ex.sendResponseHeaders(code,bytes.length);
        try(OutputStream stream=ex.getResponseBody()) { stream.write(bytes); }
    }
    private void menu() {
        try (Scanner sc = new Scanner(System.in)) {
            while (true) {
                System.out.println("\n=== WM_W ===\n1. Ver ciudades\n2. Cambiar ciudad de una WS\n3. Ver ultimo clima\n0. Salir");
                if (!sc.hasNextLine()) return;
                switch (sc.nextLine().trim()) {
                    case "1" -> System.out.println(stations.snapshot());
                    case "2" -> {
                        System.out.print("ID (ej. WS-01): "); if (!sc.hasNextLine()) return;
                        String id = sc.nextLine().trim(); System.out.print("Ciudad,ISO (ej. Madrid,ES): ");
                        if (!sc.hasNextLine()) return;
                        try { stations.put(id,sc.nextLine().trim()); delivered.remove(id); samples.remove(id); schedulePolls(); }
                        catch(Exception e) { System.err.println("Ciudad no actualizada: " + e.getMessage()); }
                    }
                    case "3" -> System.out.println("Ver GET /api/weather/status en puerto administrativo");
                    case "0" -> { return; }
                    default -> System.out.println("Opcion no valida");
                }
            }
        }
    }
    /** Certificado público de API_Central/ingress; la verificación de hostname sigue activa. */
    private static HttpClient centralClient() {
        HttpClient.Builder builder=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3));
        String file=System.getenv().getOrDefault("WM_WEATHER_CENTRAL_CERT_FILE","");
        if(file.isBlank())return builder.build();
        try {
            var cf=CertificateFactory.getInstance("X.509");
            java.security.cert.Certificate cert;
            try(var in=Files.newInputStream(Path.of(file))){cert=cf.generateCertificate(in);}
            KeyStore store=KeyStore.getInstance(KeyStore.getDefaultType());store.load(null,null);
            store.setCertificateEntry("api-central",cert);
            TrustManagerFactory tm=TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tm.init(store);
            SSLContext ctx=SSLContext.getInstance("TLS");ctx.init(null,tm.getTrustManagers(),null);
            return builder.sslContext(ctx).build();
        }catch(Exception e){throw new IllegalStateException("Certificado API_Central invalido: "+e.getMessage(),e);}
    }
    private static String env(String k,String fallback) { return System.getenv().getOrDefault(k,fallback); }
}
