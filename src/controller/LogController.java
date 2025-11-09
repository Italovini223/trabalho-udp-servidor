package controller;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.text.SimpleDateFormat;
import java.util.Date;

public class LogController {
    private final File logFile = new File("log_servidor.txt");

    public synchronized void log(String op, String ip, int porta, String msg) {
        try {
            String hora = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
            String linha = String.format("[%s] %s %s:%d -> %s%n", hora, op, ip, porta, msg);
            Files.write(logFile.toPath(), linha.getBytes("UTF-8"), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ignored) { }
    }
}
