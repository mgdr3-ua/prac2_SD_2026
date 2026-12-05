package es.ua.sd.weather;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/** Configuracion persistente de las ciudades, modificable en caliente. */
public final class StationCities {
    private final Map<String,String> cities = new TreeMap<>();
    private final Path file;
    public StationCities(Path file, String defaults) throws IOException {
        this.file = file;
        if (Files.exists(file)) {
            Properties props = new Properties();
            try (InputStream is = Files.newInputStream(file)) { props.load(is); }
            for (String id : props.stringPropertyNames()) setInMemory(id, props.getProperty(id));
        } else {
            for (String v : defaults.split(";")) {
                int p = v.indexOf('=');
                if (p > 0) setInMemory(v.substring(0,p).trim(), v.substring(p+1).trim());
            }
            save();
        }
    }
    public static boolean validId(String id) { return id != null && id.matches("[A-Za-z0-9][A-Za-z0-9_-]{1,39}"); }
    public static boolean validCity(String city) { return city != null && !city.isBlank() && city.length() <= 100 && !city.contains("\n") && !city.contains("\r"); }
    private void setInMemory(String id, String city) { if (!validId(id) || !validCity(city)) throw new IllegalArgumentException("Estacion/ciudad invalidas"); cities.put(id, city); }
    public synchronized void put(String id, String city) throws IOException {
        if (!validId(id) || !validCity(city)) throw new IllegalArgumentException("Estacion/ciudad invalidas");
        String old = cities.put(id, city);
        try { save(); } catch(IOException e) { if(old==null) cities.remove(id); else cities.put(id,old); throw e; }
    }
    public synchronized void remove(String id) throws IOException {
        String old = cities.remove(id);
        try { save(); } catch(IOException e) { if(old!=null) cities.put(id, old); throw e; }
    }
    public synchronized Map<String,String> snapshot() { return new TreeMap<>(cities); }
    public synchronized String get(String id) { return cities.get(id); }
    private void save() throws IOException {
        Path parent = file.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path temp = Files.createTempFile(parent, "wm-weather-", ".tmp");
        try {
            Properties props = new Properties(); props.putAll(cities);
            try(OutputStream os = Files.newOutputStream(temp)) { props.store(os, "Ciudades de las estaciones (modificables en caliente)"); }
            try { Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
            catch(AtomicMoveNotSupportedException ex) { Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING); }
        } finally { Files.deleteIfExists(temp); }
    }
}
