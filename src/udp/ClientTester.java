package udp;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;

/**
 * Client-only tester para rodar todos os serviços contra um servidor UDP existente.
 *
 * Cole em src/udp/ClientTester.java e dê Play na classe `udp.ClientTester`.
 *
 * Não inicia o servidor — conecta ao host/port configurados (por padrão localhost:1500).
 *
 * Formatos usados:
 * - REGISTER -> "REGISTER\n\n"
 * - LIST     -> "LIST\n\n"
 * - UPLOAD   -> "UPLOAD\n<filename>\n<seq>\n<total>\n\n" + <bytes>
 * - GETCHUNK -> "GETCHUNK\n<filename>\n<seq>\n\n"
 * - DOWNLOAD -> "DOWNLOAD\n<filename>\n\n"
 */
public class ClientTester {
    private static final String SERVER_HOST = "127.0.0.1";
    private static final int SERVER_PORT = 1500;
    private static final int MAX_PACKET = 65507;
    private static final int TIMEOUT_MS = 2000;

    public static void main(String[] args) {
        try {
            InetAddress serverAddr = InetAddress.getByName(SERVER_HOST);
            try (DatagramSocket sock = new DatagramSocket()) {
                sock.setSoTimeout(TIMEOUT_MS);

                // 1) REGISTER
                sendText(sock, serverAddr, SERVER_PORT, "REGISTER\n\n");
                receiveOnce(sock, "REGISTER response");

                // 2) LIST
                sendText(sock, serverAddr, SERVER_PORT, "LIST\n\n");
                receiveOnce(sock, "LIST response");

                // 3) UPLOAD (single chunk) - header fields without labels
                String filename = "client_test_auto.txt";
                byte[] payload = "Client automated upload content\n".getBytes(StandardCharsets.UTF_8);
                String uploadHeader = "UPLOAD\n" + filename + "\n0\n1\n\n"; // seq=0, total=1
                byte[] uploadPacket = concat(uploadHeader.getBytes(StandardCharsets.UTF_8), payload);
                sendRaw(sock, serverAddr, SERVER_PORT, uploadPacket);
                receiveOnce(sock, "ACK for UPLOAD");

                // 4) GETCHUNK (request chunk 0)
                String getchunk = "GETCHUNK\n" + filename + "\n0\n\n";
                sendText(sock, serverAddr, SERVER_PORT, getchunk);
                receiveOnce(sock, "GETCHUNK / FILEDATA");

                // 5) DOWNLOAD (ask whole file)
                String download = "DOWNLOAD\n" + filename + "\n\n";
                sendText(sock, serverAddr, SERVER_PORT, download);
                // collect FILEDATA packets and reassemble file
                Map<Integer, byte[]> received = new ConcurrentHashMap<>();
                int expectedTotal = -1;
                long start = System.currentTimeMillis();
                while (System.currentTimeMillis() - start < 5000) {
                    byte[] pkt = receiveRaw(sock, "DOWNLOAD stream");
                    if (pkt == null) break; // timeout
                    int headerEnd = findHeaderEnd(pkt);
                    if (headerEnd <= 0) continue;
                    String header = new String(Arrays.copyOfRange(pkt, 0, headerEnd), StandardCharsets.UTF_8);
                    String[] hl = header.split("\\r?\\n");
                    String cmd = hl[0].trim();
                    if ("FILEDATA".equalsIgnoreCase(cmd)) {
                        String fname = hl.length > 1 ? hl[1].trim() : filename;
                        int seq = hl.length > 2 ? Integer.parseInt(hl[2].trim()) : 0;
                        int total = hl.length > 3 ? Integer.parseInt(hl[3].trim()) : 1;
                        expectedTotal = total;
                        byte[] body = Arrays.copyOfRange(pkt, headerEnd, pkt.length);
                        received.put(seq, body);
                        System.out.println("RECV FILEDATA seq=" + seq + " total=" + total + " bytes=" + body.length);
                        if (received.size() == expectedTotal) {
                            // assemble
                            File outDir = new File("client_files"); if (!outDir.exists()) outDir.mkdirs();
                            File out = new File(outDir, fname);
                            try (FileOutputStream fos = new FileOutputStream(out)) {
                                for (int i = 0; i < expectedTotal; i++) {
                                    byte[] part = received.get(i);
                                    if (part == null) throw new IOException("missing chunk " + i);
                                    fos.write(part);
                                }
                            }
                            System.out.println("DOWNLOAD complete -> " + out.getAbsolutePath());
                            break;
                        }
                    } else if ("NOTIFY".equalsIgnoreCase(cmd)) {
                        System.out.println("RECV notification while downloading:\n" + header);
                    } else {
                        System.out.println("RECV (ignored) header:\n" + header);
                    }
                }

                System.out.println("ClientTester finished.");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void sendText(DatagramSocket sock, InetAddress addr, int port, String txt) throws Exception {
        byte[] data = txt.getBytes(StandardCharsets.UTF_8);
        sendRaw(sock, addr, port, data);
        System.out.println("SENT text -> " + escapeNewlines(txt));
    }

    private static void sendRaw(DatagramSocket sock, InetAddress addr, int port, byte[] data) throws Exception {
        DatagramPacket p = new DatagramPacket(data, data.length, addr, port);
        sock.send(p);
        System.out.println("SENT " + data.length + " bytes to " + addr.getHostAddress() + ":" + port);
    }

    private static void receiveOnce(DatagramSocket sock, String why) throws Exception {
        byte[] buf = new byte[MAX_PACKET];
        DatagramPacket p = new DatagramPacket(buf, buf.length);
        try {
            sock.receive(p);
        } catch (java.net.SocketTimeoutException e) {
            System.out.println("TIMEOUT waiting for: " + why);
            return;
        }
        byte[] data = Arrays.copyOf(p.getData(), p.getLength());
        // tenta imprimir como texto; se detectado binário, imprime preview hex e também tentativa de mostrar cabeçalho textual
        if (looksBinary(data)) {
            // tenta extrair header se possível (header termina em \n\n)
            int headerEnd = findHeaderEnd(data);
            if (headerEnd > 0) {
                String header = new String(Arrays.copyOfRange(data, 0, headerEnd), StandardCharsets.UTF_8);
                byte[] body = Arrays.copyOfRange(data, headerEnd, data.length);
                System.out.println("RECV (" + why + ") from " + p.getAddress().getHostAddress() + ":" + p.getPort() +
                        " - " + data.length + " bytes (binary). Header:");
                System.out.println(header);
                System.out.println("Body preview (hex):");
                System.out.println(hexPreview(body, 160));
            } else {
                System.out.println("RECV (" + why + ") from " + p.getAddress().getHostAddress() + ":" + p.getPort() +
                        " - " + data.length + " bytes (binary). Preview (hex):");
                System.out.println(hexPreview(data, 160));
            }
        } else {
            String asText = new String(data, StandardCharsets.UTF_8);
            System.out.println("RECV (" + why + ") from " + p.getAddress().getHostAddress() + ":" + p.getPort() +
                    " - text:");
            System.out.println(asText);
        }
    }

    private static byte[] receiveRaw(DatagramSocket sock, String why) throws Exception {
        byte[] buf = new byte[MAX_PACKET];
        DatagramPacket p = new DatagramPacket(buf, buf.length);
        try {
            sock.receive(p);
        } catch (java.net.SocketTimeoutException e) {
            System.out.println("TIMEOUT waiting for: " + why);
            return null;
        }
        return Arrays.copyOf(p.getData(), p.getLength());
    }

    private static boolean looksBinary(byte[] d) {
        for (int i = 0; i < Math.min(d.length, 64); i++) {
            int b = d[i] & 0xFF;
            if (b == 0) return true;
            if (b < 9) return true;
        }
        return false;
    }

    private static int findHeaderEnd(byte[] dados) {
        for (int i = 0; i < dados.length - 1; i++) {
            if (dados[i] == '\n' && dados[i + 1] == '\n') return i + 2;
            if (i + 3 < dados.length && dados[i] == '\r' && dados[i + 1] == '\n' && dados[i + 2] == '\r' && dados[i + 3] == '\n')
                return i + 4;
        }
        return -1;
    }

    private static String hexPreview(byte[] d, int max) {
        StringBuilder sb = new StringBuilder();
        int lim = Math.min(d.length, max);
        for (int i = 0; i < lim; i++) {
            sb.append(String.format("%02X ", d[i]));
            if ((i + 1) % 16 == 0) sb.append("\n");
        }
        if (d.length > lim) sb.append("\n...");
        return sb.toString();
    }

    private static String escapeNewlines(String s) {
        return s.replace("\n", "\\n").replace("\r", "\\r");
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

}
