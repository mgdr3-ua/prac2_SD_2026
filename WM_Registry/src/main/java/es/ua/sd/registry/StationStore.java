package es.ua.sd.registry;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** Almacenamiento duradero de registros; NO almacena tokens en claro. */
public final class StationStore {
    public record Station(String id, String location, String tokenHash, long expiry) {}
    public record Registration(String token, Station station) {}
    private final Map<String, Station> stations = new HashMap<>();
    private final Path file;
    private final long ttlSeconds;
    private final SecureRandom rng = new SecureRandom();
    public StationStore(Path file, long ttlSeconds) throws IOException {
        this.file = file; this.ttlSeconds = ttlSeconds;
        if (Files.exists(file)) {
            Properties props = new Properties();
            try (InputStream is = Files.newInputStream(file)) { props.load(is); }
            for (String id : props.stringPropertyNames()) {
                // Almacenar codificando la ID como base64 URL evita colisiones en claves de Properties.
                String[] parts = props.getProperty(id).split("\\|", -1);
                if (parts.length != 3) throw new IOException("Datos Registry corruptos para " + id);
                stations.put(id, new Station(id, parts[0], parts[1], Long.parseLong(parts[2])));
            }
        }
    }
    public synchronized Registration register(String id, String location) throws IOException {
        if (stations.containsKey(id)) throw new IllegalStateException("La estacion ya esta registrada");
        byte[] raw = new byte[32]; rng.nextBytes(raw);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
        Station station = new Station(id, location, hash(token), Instant.now().getEpochSecond() + ttlSeconds);
        stations.put(id, station);
        try { save(); } catch (IOException e) { stations.remove(id); throw e; }
        return new Registration(token, station);
    }
    /** Reemite un token y revoca inmediatamente el anterior. */
    public synchronized Registration renew(String id) throws IOException {
        Station old = stations.get(id);
        if (old == null) throw new IllegalStateException("Estacion no registrada");
        byte[] raw = new byte[32]; rng.nextBytes(raw);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
        Station updated = new Station(id, old.location(), hash(token), Instant.now().getEpochSecond() + ttlSeconds);
        stations.put(id, updated);
        try { save(); } catch(IOException ex) { stations.put(id, old); throw ex; }
        return new Registration(token, updated);
    }
    public synchronized Station get(String id) { return stations.get(id); }
    public synchronized boolean authenticate(String id, String token) {
        Station s = stations.get(id);
        return s != null && !token.isEmpty() && Instant.now().getEpochSecond() < s.expiry()
                && MessageDigest.isEqual(hash(token).getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                        s.tokenHash().getBytes(java.nio.charset.StandardCharsets.US_ASCII));
    }
    public synchronized boolean delete(String id) throws IOException {
        Station prev = stations.remove(id);
        if (prev == null) return false;
        try { save(); } catch (IOException e) { stations.put(id, prev); throw e; }
        return true;
    }
    private static String hash(String secret) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(secret.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    private void save() throws IOException {
        Path parent = file.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path temp = Files.createTempFile(parent, "stations-", ".tmp");
        try {
            try { Files.setPosixFilePermissions(temp, EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)); }
            catch (UnsupportedOperationException ignored) { }
            Properties p = new Properties();
            for (Station s : stations.values()) p.setProperty(s.id(), s.location() + "|" + s.tokenHash() + "|" + s.expiry());
            try (OutputStream os = Files.newOutputStream(temp)) { p.store(os, "WaterManagement Registry: hashes SHA256, NO tokens claros"); }
            try { Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
            catch (AtomicMoveNotSupportedException e) { Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING); }
        } finally { Files.deleteIfExists(temp); }
    }
}
