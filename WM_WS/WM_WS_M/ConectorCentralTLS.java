import java.io.*;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import javax.net.ssl.*;
/** Socket TLS con validacion de la cadena y del nombre del servidor. */
public final class ConectorCentralTLS {
    private final String host;private final int port;
    private final SSLSocketFactory factory;
    public ConectorCentralTLS(String host,int port) throws Exception {
        this.host=host;this.port=port;
        String certificate=System.getenv().getOrDefault("WM_CENTRAL_CERT_FILE","");
        if(certificate.isBlank()) throw new IllegalStateException("Definir WM_CENTRAL_CERT_FILE en modo strict");
        CertificateFactory cf=CertificateFactory.getInstance("X.509");
        Certificate cert;
        try(InputStream in=Files.newInputStream(Path.of(certificate))){cert=cf.generateCertificate(in);}
        KeyStore ks=KeyStore.getInstance(KeyStore.getDefaultType());ks.load(null,null);
        ks.setCertificateEntry("wm-central",cert);
        TrustManagerFactory tm=TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());tm.init(ks);
        SSLContext ssl=SSLContext.getInstance("TLS");ssl.init(null,tm.getTrustManagers(),null);
        factory=ssl.getSocketFactory();
    }
    public String exchange(String message) throws Exception {
        try(SSLSocket socket=(SSLSocket) factory.createSocket()) {
            socket.connect(new InetSocketAddress(host,port),3500);socket.setSoTimeout(5000);
            SSLParameters params=socket.getSSLParameters();params.setEndpointIdentificationAlgorithm("HTTPS");
            socket.setSSLParameters(params);socket.startHandshake();
            DataOutputStream output=new DataOutputStream(socket.getOutputStream());
            DataInputStream input=new DataInputStream(socket.getInputStream());
            output.writeUTF(message);output.flush();return input.readUTF();
        }
    }
}
