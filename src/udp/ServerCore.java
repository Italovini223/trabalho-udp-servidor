package udp;

import controller.ClientController;
import controller.FileController;
import controller.LogController;

import java.io.File;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.file.Files;
import java.util.Arrays;

/**
 * ServerCore: delega lógica para controllers (MVC-lite). Mantém apenas a
 * responsabilidade de parsing de pacotes e envio/resposta via socket.
 */
public class ServerCore {

    private final DatagramSocket socket;
    private final LogController log;
    private final FileController fileController;
    private final ClientController clientController;

    public ServerCore(DatagramSocket socket) {
        this.socket = socket;
        this.log = new LogController();
        this.fileController = new FileController(log);
        this.clientController = new ClientController();
        this.fileController.startCleanupThread();
    }

    public void handlePacket(byte[] dados, InetAddress endereco, int porta) {
        try {
            int fim = findHeaderEnd(dados);
            if (fim < 0) return;
            String cabec = new String(dados, 0, fim, "UTF-8");
            byte[] corpo = Arrays.copyOfRange(dados, fim, dados.length);
            if (corpo.length > 0 && (corpo[0] == '\n' || corpo[0] == '\r')) {
                int skip = 0; while (skip < corpo.length && (corpo[skip] == '\n' || corpo[skip] == '\r')) skip++; corpo = Arrays.copyOfRange(corpo, skip, corpo.length);
            }
            String[] linhas = cabec.split("\\r?\\n");
            String cmd = linhas[0].trim().toUpperCase();

            if ("REGISTER".equals(cmd)) {
                clientController.register(endereco, porta);
                sendText("REGISTERED\n\n", endereco, porta);
                log.log("REGISTER", endereco.getHostAddress(), porta, "Cliente registrado para notificações");
            } else if ("LIST".equals(cmd)) {
                StringBuilder sb = new StringBuilder();
                for (String f : fileController.listFiles()) sb.append(f).append('\n');
                sendText("LIST\n" + sb.toString() + "\n\n", endereco, porta);
                log.log("LIST", endereco.getHostAddress(), porta, "Enviada lista de arquivos");
            } else if ("UPLOAD".equals(cmd)) {
                if (linhas.length < 4) { sendText("ERROR\nUPLOAD malformado\n\n", endereco, porta); return; }
                String nome = linhas[1];
                int seq = Integer.parseInt(linhas[2].trim());
                int total = Integer.parseInt(linhas[3].trim());
                log.log("UPLOAD_CHUNK", endereco.getHostAddress(), porta, "Recebido chunk " + (seq+1) + "/" + total + " para " + nome + " (" + corpo.length + " bytes)");
                try {
                    java.io.File assembled = fileController.storeChunk(nome, seq, total, corpo);
                    // send ACK for this chunk
                    sendText("ACK\n" + nome + "\n" + seq + "\n\n", endereco, porta);
                    log.log("ACK_SEND", endereco.getHostAddress(), porta, "ACK enviado para " + nome + " seq=" + seq);
                    if (assembled != null) {
                        // notify registered clients
                        String aviso = "NOTIFY\n" + assembled.getName() + "\nUPLOAD\n\n";
                        for (ClientController.ClientInfo c : clientController.getRegistered()) {
                            try { sendText(aviso, c.endereco, c.porta); } catch (Exception e) { log.log("NOTIFY_FAIL", c.endereco.getHostAddress(), c.porta, "Falha ao notificar: " + e.getMessage()); }
                        }
                        log.log("NOTIFY", "server", socket.getLocalPort(), "Notificados: " + assembled.getName() + " (UPLOAD)");
                    }
                } catch (Exception ex) { log.log("UPLOAD_ERR", endereco.getHostAddress(), porta, "Erro ao armazenar chunk: " + ex.getMessage()); sendText("ERROR\nFalha no upload\n\n", endereco, porta); }
            } else if ("GETCHUNK".equals(cmd)) {
                if (linhas.length < 3) { sendText("ERROR\nGETCHUNK malformado\n\n", endereco, porta); return; }
                String nomeReq = linhas[1];
                int seqReq = Integer.parseInt(linhas[2].trim());
                try {
                    FileController.ChunkData cd = fileController.readChunkFromFile(nomeReq, seqReq);
                    if (cd == null) { sendText("ERROR\nArquivo não encontrado\n\n", endereco, porta); return; }
                    byte[] header = ("FILEDATA\n" + cd.filename + "\n" + cd.seq + "\n" + cd.total + "\n\n").getBytes("UTF-8");
                    byte[] send = new byte[header.length + cd.chunk.length];
                    System.arraycopy(header, 0, send, 0, header.length);
                    System.arraycopy(cd.chunk, 0, send, header.length, cd.chunk.length);
                    socket.send(new DatagramPacket(send, send.length, endereco, porta));
                    log.log("GETCHUNK", endereco.getHostAddress(), porta, "Enviado chunk " + seqReq + " de " + nomeReq);
                } catch (Exception e) { sendText("ERROR\nFalha GETCHUNK\n\n", endereco, porta); }
            } else if ("DOWNLOAD".equals(cmd)) {
                if (linhas.length < 2) { sendText("ERROR\nDOWNLOAD malformado\n\n", endereco, porta); return; }
                String nome = linhas[1];
                try {
                    // read all chunks from file and send sequentially
                    File f = new File("server_files", nome);
                    if (!f.exists()) { sendText("ERROR\nArquivo não encontrado\n\n", endereco, porta); log.log("DOWNLOAD_FAIL", endereco.getHostAddress(), porta, "Arquivo não encontrado: " + nome); }
                    else {
                        byte[] all = Files.readAllBytes(f.toPath());
                        int total = (all.length + FileController.CHUNK_SIZE - 1) / FileController.CHUNK_SIZE;
                        for (int i = 0; i < total; i++) {
                            int start = i * FileController.CHUNK_SIZE; int end = Math.min(all.length, start + FileController.CHUNK_SIZE);
                            byte[] chunk = Arrays.copyOfRange(all, start, end);
                            String cab = "FILEDATA\n" + f.getName() + "\n" + i + "\n" + total + "\n\n";
                            byte[] hb = cab.getBytes("UTF-8");
                            byte[] enviar = new byte[hb.length + chunk.length];
                            System.arraycopy(hb, 0, enviar, 0, hb.length);
                            System.arraycopy(chunk, 0, enviar, hb.length, chunk.length);
                            DatagramPacket p = new DatagramPacket(enviar, enviar.length, endereco, porta);
                            socket.send(p);
                        }
                        log.log("DOWNLOAD", endereco.getHostAddress(), porta, "Enviado arquivo: " + nome);
                    }
                } catch (Exception e) { sendText("ERROR\nFalha DOWNLOAD\n\n", endereco, porta); }
            } else {
                sendText("ERROR\nComando desconhecido\n\n", endereco, porta);
            }

        } catch (Exception e) { try { log.log("ERRO", endereco.getHostAddress(), porta, "Exceção: " + e.getMessage()); } catch (Exception ex) {} }
    }

    private void sendText(String txt, InetAddress endereco, int porta) throws IOException { byte[] b = txt.getBytes("UTF-8"); DatagramPacket p = new DatagramPacket(b, b.length, endereco, porta); socket.send(p); }

    private int findHeaderEnd(byte[] dados) { for (int i = 0; i < dados.length - 1; i++) { if (dados[i] == '\n' && dados[i+1] == '\n') return i+2; if (i+3 < dados.length && dados[i] == '\r' && dados[i+1] == '\n' && dados[i+2] == '\r' && dados[i+3] == '\n') return i+4; } return -1; }

    /**
     * Exposto para permitir logging a partir de `Servidor` principal.
     */
    public void logPublic(String op, String ip, int porta, String msg) {
        log.log(op, ip, porta, msg);
    }
}
