package controller;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * FileController: responsabilidade por armazenar chunks recebidos, montar arquivos
 * e fornecer acesso a chunks para envio (GETCHUNK/DOWNLOAD).
 */
public class FileController {
    public static final int CHUNK_SIZE = 60000;
    private final File pasta = new File("server_files");

    private final Map<String, Map<Integer, byte[]>> uploadBuffers = new ConcurrentHashMap<String, Map<Integer,byte[]>>();
    private final Map<String, Integer> expectedTotal = new ConcurrentHashMap<String, Integer>();
    private final Map<String, Long> uploadTimestamps = new ConcurrentHashMap<String, Long>();

    private final LogController log;

    public FileController(LogController log) {
        this.log = log;
        if (!pasta.exists()) pasta.mkdirs();
    }

    public void startCleanupThread() {
        Thread t = new Thread(() -> {
            try {
                while (true) {
                    long now = System.currentTimeMillis();
                    for (Map.Entry<String, Long> e : uploadTimestamps.entrySet()) {
                        if (now - e.getValue() > 5 * 60 * 1000L) {
                            String name = e.getKey();
                            uploadTimestamps.remove(name);
                            uploadBuffers.remove(name);
                            expectedTotal.remove(name);
                            log.log("CLEANUP", "server", 0, "Removidos buffers inativos para " + name);
                        }
                    }
                    Thread.sleep(60 * 1000L);
                }
            } catch (InterruptedException ex) { }
        });
        t.setDaemon(true);
        t.start();
    }

    public String[] listFiles() {
        File[] arquivos = pasta.listFiles();
        if (arquivos == null) return new String[0];
        return Arrays.stream(arquivos).filter(File::isFile).map(File::getName).toArray(String[]::new);
    }

    private String sanitize(String n) { return n.replace("..","_").replace("/","_").replace("\\","_"); }

    /**
     * Armazena um chunk recebido. Se este chunk completa o arquivo, monta o arquivo
     * no disco e retorna o File final; caso contrário retorna null.
     */
    public File storeChunk(String nomeRaw, int seq, int total, byte[] chunk) throws IOException {
        String nome = sanitize(nomeRaw);
        uploadBuffers.putIfAbsent(nome, new ConcurrentHashMap<Integer, byte[]>());
        uploadBuffers.get(nome).put(seq, chunk);
        expectedTotal.put(nome, total);
        uploadTimestamps.put(nome, System.currentTimeMillis());
        Map<Integer, byte[]> partes = uploadBuffers.get(nome);
        if (partes.size() == total) {
            File out = new File(pasta, nome);
            try (FileOutputStream fos = new FileOutputStream(out)) {
                for (int i = 0; i < total; i++) {
                    byte[] p = partes.get(i);
                    if (p == null) {
                        log.log("UPLOAD_ERROR", "server", 0, "Faltando chunk " + i + " para " + nome);
                        return null;
                    }
                    fos.write(p);
                }
            }
            uploadBuffers.remove(nome);
            expectedTotal.remove(nome);
            uploadTimestamps.remove(nome);
            log.log("UPLOAD_COMPLETE", "server", 0, "Arquivo salvo: " + nome);
            return out;
        }
        return null;
    }

    /**
     * Lê um chunk a partir de um arquivo já salvo no disco.
     */
    public ChunkData readChunkFromFile(String nome, int seq) throws IOException {
        File f = new File(pasta, nome);
        if (!f.exists()) return null;
        byte[] all = Files.readAllBytes(f.toPath());
        int total = (all.length + CHUNK_SIZE - 1) / CHUNK_SIZE;
        if (seq < 0 || seq >= total) return null;
        int start = seq * CHUNK_SIZE; int end = Math.min(all.length, start + CHUNK_SIZE);
        byte[] chunk = new byte[end - start];
        System.arraycopy(all, start, chunk, 0, chunk.length);
        return new ChunkData(nome, seq, total, chunk);
    }

    public static class ChunkData { public final String filename; public final int seq; public final int total; public final byte[] chunk; public ChunkData(String f, int s, int t, byte[] c) { this.filename=f;this.seq=s;this.total=t;this.chunk=c; } }
}
