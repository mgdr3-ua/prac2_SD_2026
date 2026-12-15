import java.io.*;
import java.net.*;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicBoolean;
/** Monitor de WS, TLS en modo strict y supervision TCP local independiente. */
public final class WM_WS_M {
    private static String hostCentral,idEstacion,ubicacion;
    private static int portCentral;
    private static boolean strict;
    private static SeguridadWS security;
    private static ConectorCentralTLS central;
    private static final AtomicBoolean authenticated=new AtomicBoolean();
    private static volatile String registryToken;
    private static final Object authLock=new Object();

    private static boolean comunicar(String legacy) {
        try {
            String result;
            if(strict) {
                if(!authenticated.get())return false;
                String wrapped=security.cifrar(legacy);
                result=central.exchange(wrapped);
                if(result.startsWith("DENEGADO|")) {
                    System.err.println("CENTRAL rechazo mensaje del Monitor: "+result);
                    if(result.contains("MENSAJE_NO_VALIDO"))authenticated.set(false);
                    return false;
                }
                result=security.descifrar(result,null);
            } else {
                try(Socket socket=new Socket()) {
                    socket.connect(new InetSocketAddress(hostCentral,portCentral),3500);
                    socket.setSoTimeout(5000);
                    DataOutputStream out=new DataOutputStream(socket.getOutputStream());
                    out.writeUTF(legacy);out.flush();
                    result=new DataInputStream(socket.getInputStream()).readUTF();
                }
            }
            boolean ok=result.startsWith("STATUS#OK#");
            if(!ok)System.err.println("CENTRAL rechazo "+legacy.split("#")[0]+": "+result);
            return ok;
        }catch(Exception e){System.err.println("Monitor: CENTRAL no responde o mensaje invalido: "+e.getMessage());return false;}
    }
    private static boolean autenticar(boolean renovarToken) {
        synchronized(authLock) {
            if(!strict)return true;
            try {
                if(renovarToken) registryToken=RegistryClient.renew(idEstacion);
                else registryToken=RegistryClient.ensureRegistered(idEstacion,ubicacion);
                String response=central.exchange("AUTENTICAR|"+idEstacion+"|"+registryToken);
                String[] r=response.split("\\|",-1);
                if(r.length!=4 || !"AUTORIZADO".equals(r[0]) || !idEstacion.equals(r[1])) {
                    authenticated.set(false);
                    System.err.println("CENTRAL deniega autenticacion de "+idEstacion+": "+response);
                    return false;
                }
                security.instalar(Integer.parseInt(r[2]),r[3]);
                authenticated.set(true);
                System.out.println("Monitor "+idEstacion+" autenticado por TLS; clave AES version "+r[2]+" instalada (no se muestra).");
                return true;
            }catch(Exception e) {
                authenticated.set(false);
                System.err.println("Monitor: imposible autenticar con CENTRAL/Registry: "+e.getMessage());return false;
            }
        }
    }
    private static void menu() {
        if(!strict)return;
        Thread t=new Thread(()->{
            Scanner in=new Scanner(System.in);
            System.out.println("Monitor: 1=reautenticar con CENTRAL, 2=renovar token Registry y reautenticar");
            while(in.hasNextLine()) {
                String option=in.nextLine().trim();
                if("1".equals(option))autenticar(false);
                else if("2".equals(option))autenticar(true);
                else System.out.println("Opciones disponibles: 1 / 2");
            }
        },"Menu-Monitor");t.setDaemon(true);t.start();
    }
    public static void main(String[] args) {
        if(args.length!=4 && args.length!=5){System.out.println("Uso: WM_WS_M <puerto_monitor> <host_central> <puerto_central> <WS-ID> [ubicacion]");return;}
        int portMonitor;
        try{portMonitor=Integer.parseInt(args[0]);portCentral=Integer.parseInt(args[2]);}
        catch(NumberFormatException e){System.err.println("Puertos invalidos");return;}
        hostCentral=args[1];idEstacion=args[3];ubicacion=args.length==5?args[4]:"River Park";
        strict=!"compat".equalsIgnoreCase(System.getenv().getOrDefault("WM_SECURITY_MODE","strict"));
        security=new SeguridadWS(idEstacion);
        try {
            if(strict){
                if(!RegistryClient.enabled())throw new IllegalStateException("WM_REGISTRY_URL obligatorio en modo strict");
                central=new ConectorCentralTLS(hostCentral,portCentral);
                if(!autenticar(false))throw new IllegalStateException("No se pudo completar autenticacion inicial");
            }else {
                // Compatibilidad Release 1 con alta HTTPS opcional para pruebas de regresion.
                if(RegistryClient.enabled())RegistryClient.ensureRegistered(idEstacion,ubicacion);
                if(!comunicar("REGISTRO#"+idEstacion+"#"+ubicacion))
                    throw new IllegalStateException("Registro TCP inicial fallido");
            }
        }catch(Exception e){System.err.println("Monitor no se inicia sin autorizacion: "+e.getMessage());return;}
        comunicar("ESTADO#"+idEstacion+"#DESCONECTADA");
        menu();
        try(ServerSocket server=new ServerSocket(portMonitor)) {
            System.out.println("Monitor "+idEstacion+" escuchando Engine en "+portMonitor);
            boolean issue=false;
            while(!Thread.currentThread().isInterrupted()) {
                try(Socket client=server.accept()){
                    client.setSoTimeout(8000);
                    DataInputStream in=new DataInputStream(client.getInputStream());
                    DataOutputStream out=new DataOutputStream(client.getOutputStream());
                    out.writeUTF("ID#"+idEstacion);out.flush();
                    System.out.println("Engine "+idEstacion+" conectado.");
                    boolean online=false;
                    int heartbeats=0;
                    while(true){
                        out.writeUTF("PING");out.flush();
                        String reply=in.readUTF();
                        // Engine confirma el numero de version de clave realmente instalada.
                        boolean ready= !strict && "OK".equals(reply) ||
                                strict && reply.startsWith("OK#"+security.versionActual()+"#") && authenticated.get();
                        boolean idle=!strict || reply.endsWith("#IDLE");
                        if(ready){
                            if(issue) {
                                if(comunicar("AVERIA#"+idEstacion+"#RESUELTA")) issue=false;
                            }
                            // Heartbeat periódico de reconciliación: tras reiniciar CENTRAL
                            // recupera el estado sin reiniciar Monitor ni Engine.
                            // NO declarar disponible una estación que sigue regando.
                            if(idle && !issue && ( !online || (++heartbeats % 10 == 0) )
                                    && comunicar("ESTADO#"+idEstacion+"#DISPONIBLE"))online=true;
                        }else if("KO".equals(reply)||"KO#FUGA".equals(reply)) {
                            if(!issue)issue=comunicar("AVERIA#"+idEstacion+"#FUGA");
                            online=false;
                        }else {
                            // NO confundir la clave no instalada con una fuga fisica.
                            if(online){comunicar("ESTADO#"+idEstacion+"#FUERA_SERVICIO");online=false;}
                            if(!authenticated.get())System.err.println("Monitor: reautenticacion necesaria (menu 1)");
                        }
                        Thread.sleep(1000);
                    }
                }catch(InterruptedException e){Thread.currentThread().interrupt();}
                catch(IOException e){
                    System.err.println("Engine desconectado: "+e.getMessage());
                    if(!issue)issue=comunicar("AVERIA#"+idEstacion+"#FUGA");
                }
            }
        }catch(IOException e){System.err.println("Monitor no pudo abrir socket: "+e.getMessage());}
    }
}
