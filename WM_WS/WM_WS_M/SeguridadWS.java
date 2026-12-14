import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;

/** Contrato ENC2 de CENTRAL. Clave individual publicada en un volumen Docker privado. */
public final class SeguridadWS {
    private static final SecureRandom RANDOM = new SecureRandom();
    private final String stationId;
    private final Path keyFile, noncesFile;
    private int version;
    private byte[] key;
    private final Set<String> received = new HashSet<>();
    private boolean noncesLoaded;

    public SeguridadWS(String stationId) {
        this.stationId=stationId;
        keyFile=Path.of(System.getenv().getOrDefault("WM_WS_KEY_FILE", "./data/estacion.key"));
        noncesFile=Path.of(System.getenv().getOrDefault("WM_WS_NONCES_FILE", "./data/nonces.log"));
    }
    public synchronized void instalar(int nuevaVersion, String base64) throws Exception {
        byte[] raw=Base64.getDecoder().decode(base64);
        if(nuevaVersion<=0 || raw.length!=32) throw new GeneralSecurityException("Clave/version AES incorrecta");
        if(version>nuevaVersion) throw new GeneralSecurityException("Retroceso de version de clave");
        String contents=stationId+"|"+nuevaVersion+"|"+base64+"\n";
        Path parent=keyFile.toAbsolutePath().getParent();Files.createDirectories(parent);
        Path tmp=Files.createTempFile(parent,"clave-ws-",".tmp");
        try {
            privateFile(tmp);
            Files.writeString(tmp,contents,StandardCharsets.UTF_8);
            Files.move(tmp,keyFile,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
            privateFile(keyFile);
        }finally{Files.deleteIfExists(tmp);}
        key=raw;version=nuevaVersion;
    }
    private static void privateFile(Path f) throws Exception {
        try {Files.setPosixFilePermissions(f, EnumSet.of(PosixFilePermission.OWNER_READ,PosixFilePermission.OWNER_WRITE));}
        catch(UnsupportedOperationException ignored) { }
    }
    public synchronized int versionActual() {
        try{reload();}catch(Exception e){System.err.println("WS: clave no disponible: "+e.getMessage());}
        return version;
    }
    private void reload() throws Exception {
        if(!Files.exists(keyFile))return;
        String[] parts=Files.readString(keyFile,StandardCharsets.UTF_8).trim().split("\\|",-1);
        if(parts.length!=3 || !stationId.equals(parts[0])) throw new GeneralSecurityException("Archivo de clave incorrecto");
        int v=Integer.parseInt(parts[1]);
        if(v==version && key!=null)return;
        if(v<version)throw new GeneralSecurityException("Clave antigua prohibida");
        byte[] raw=Base64.getDecoder().decode(parts[2]);
        if(raw.length!=32)throw new GeneralSecurityException("AES-256 requerido");
        version=v;key=raw;
    }
    private void ready() throws Exception {reload();if(key==null)throw new GeneralSecurityException("Engine aun no autenticado");}
    public synchronized String cifrar(String legacy) throws Exception {
        ready();
        String texto=ProtocoloV2.desdeLegacy(legacy);
        byte[] nonce=new byte[12];RANDOM.nextBytes(nonce);
        Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE,new SecretKeySpec(key,"AES"),new GCMParameterSpec(128,nonce));
        cipher.updateAAD((stationId+"|"+version).getBytes(StandardCharsets.UTF_8));
        byte[] cifrado=cipher.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        return "ENC2|"+stationId+"|"+version+"|"+Base64.getEncoder().encodeToString(nonce)+"|"+Base64.getEncoder().encodeToString(cifrado);
    }
    public synchronized String descifrar(String raw, String kafkaKey) throws Exception {
        ready();
        String[] x=raw.split("\\|",-1);
        if(x.length!=5 || !"ENC2".equals(x[0]) || !stationId.equals(x[1]) ||
           (kafkaKey!=null && !stationId.equals(kafkaKey)))throw new GeneralSecurityException("Estacion o cabecera ENC2 no valida");
        if(!Integer.toString(version).equals(x[2]))throw new GeneralSecurityException("Version de clave revocada");
        byte[] nonce=Base64.getDecoder().decode(x[3]);
        if(nonce.length!=12)throw new GeneralSecurityException("Nonce invalido");
        Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE,new SecretKeySpec(key,"AES"),new GCMParameterSpec(128,nonce));
        cipher.updateAAD((stationId+"|"+version).getBytes(StandardCharsets.UTF_8));
        String texto=new String(cipher.doFinal(Base64.getDecoder().decode(x[4])),StandardCharsets.UTF_8);
        // Primero autenticar GCM; registrar nonce antes de ejecutar la accion.
        String signature=version+":"+x[3];
        if(!noncesLoaded){
            if(Files.exists(noncesFile)) received.addAll(Files.readAllLines(noncesFile,StandardCharsets.UTF_8));
            noncesLoaded=true;
        }
        if(received.contains(signature))throw new GeneralSecurityException("Mensaje repetido");
        Files.createDirectories(noncesFile.toAbsolutePath().getParent());
        Files.writeString(noncesFile,signature+"\n",StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,StandardOpenOption.APPEND);
        privateFile(noncesFile);
        received.add(signature);
        String legacy=ProtocoloV2.aLegacy(texto);
        String[] fields=legacy.split("#",-1);
        // Comprobar que la identidad autenticada no se suplanta en el contenido.
        String action=fields[0];
        int idIndex=("INICIAR".equals(action)||"PARAR".equals(action)||"BLOQUEAR".equals(action)||"ACTIVAR".equals(action))?2:
                     ("INICIADO".equals(action)||"FINALIZADO".equals(action)||"RECHAZADO".equals(action)||"PROGRESO".equals(action))?2:
                     ("ESTADO".equals(action)||"AVERIA".equals(action)||"SOLICITUD_RIEGO".equals(action))?1:-1;
        if(idIndex>=0 && (fields.length<=idIndex || !stationId.equals(fields[idIndex])))
            throw new GeneralSecurityException("Identidad de estacion incoherente");
        return legacy;
    }
}
