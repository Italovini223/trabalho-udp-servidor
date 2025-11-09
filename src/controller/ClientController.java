package controller;

import java.net.InetAddress;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class ClientController {
    public static class ClientInfo {
        public final InetAddress endereco;
        public final int porta;
        public ClientInfo(InetAddress e, int p) { this.endereco = e; this.porta = p; }
        @Override public boolean equals(Object o) { if (!(o instanceof ClientInfo)) return false; ClientInfo c=(ClientInfo)o; return endereco.equals(c.endereco) && porta==c.porta; }
        @Override public int hashCode() { return endereco.hashCode()*31 + porta; }
    }

    private final Set<ClientInfo> registrados = ConcurrentHashMap.newKeySet();

    public void register(InetAddress endereco, int porta) {
        registrados.add(new ClientInfo(endereco, porta));
    }

    public Set<ClientInfo> getRegistered() { return registrados; }
}
