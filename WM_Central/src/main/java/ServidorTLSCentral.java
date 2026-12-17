import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

public final class ServidorTLSCentral {

    private ServidorTLSCentral() {
    }

    public static SSLServerSocket crear(int puerto) throws Exception {

        String archivo = System.getenv("WM_CENTRAL_KEYSTORE_FILE");
        String password = System.getenv("WM_CENTRAL_KEYSTORE_PASSWORD");

        if (archivo == null || archivo.isBlank() || password == null || password.isBlank()) {
            throw new IllegalStateException("Faltan las credenciales TLS del servidor Central");
        }

        // Almacen PKCS12: certificado y clave privada de Central.
        KeyStore almacen = KeyStore.getInstance("PKCS12");

        char[] clave = password.toCharArray();

        try (InputStream entrada =
                     Files.newInputStream(Path.of(archivo))) {
            almacen.load(entrada, clave);
        }

        KeyManagerFactory gestores = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());

        gestores.init(almacen, clave);

        SSLContext contexto = SSLContext.getInstance("TLS");
        contexto.init(gestores.getKeyManagers(), null, null);

        SSLServerSocket servidor = (SSLServerSocket)contexto.getServerSocketFactory().createServerSocket(puerto);

        servidor.setEnabledProtocols(new String[]{"TLSv1.3"});

        // La identidad de la WS se verificara mediante el token
        // recibido despues del establecimiento de TLS.
        servidor.setNeedClientAuth(false);

        return servidor;
    }
}