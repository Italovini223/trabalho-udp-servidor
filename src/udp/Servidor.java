package udp;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Arrays;

/**
 * Classe mínima `Servidor` que apenas gerencia o socket e delega a lógica ao
 * `ServerCore` (separação de responsabilidades).
 */
public class Servidor {
    private static final int PORTA = 1500;
    private static final int MAX_PACKET = 65507;

    public static void main(String[] args) throws Exception {
        DatagramSocket socket = new DatagramSocket(PORTA);
        ServerCore core = new ServerCore(socket);
        core.logPublic("INICIO", "0.0.0.0", PORTA, "Servidor iniciado na porta " + PORTA);
    System.out.println("Servidor UDP iniciado na porta " + PORTA);

        byte[] buf = new byte[MAX_PACKET];
        while (true) {
            try {
                DatagramPacket pacote = new DatagramPacket(buf, buf.length);
                socket.receive(pacote);
                final byte[] dados = Arrays.copyOf(pacote.getData(), pacote.getLength());
                final InetAddress endereco = pacote.getAddress();
                final int porta = pacote.getPort();
                new Thread(() -> core.handlePacket(dados, endereco, porta)).start();
            } catch (Exception e) {
                core.logPublic("ERRO", "0.0.0.0", PORTA, "Erro no receive: " + e.getMessage());
            }
        }
    }
}
