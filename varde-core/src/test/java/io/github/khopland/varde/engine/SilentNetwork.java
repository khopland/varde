package io.github.khopland.varde.engine;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** What is between a node and its database: it can drop their connections without telling either end, as a firewall does. */
final class SilentNetwork implements AutoCloseable {

    private static final class Link {
        volatile boolean dropped;
    }

    private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final List<Link> links = new CopyOnWriteArrayList<>();

    SilentNetwork(int databasePort) throws IOException {
        Thread.startVirtualThread(() -> {
            try {
                while (true) {
                    Socket node = server.accept();
                    Socket database = new Socket(InetAddress.getLoopbackAddress(), databasePort);
                    sockets.addAll(List.of(node, database));
                    Link link = new Link();
                    links.add(link);
                    Thread.startVirtualThread(() -> forward(node, database, link));
                    Thread.startVirtualThread(() -> forward(database, node, link));
                }
            } catch (IOException e) {
                // closed
            }
        });
    }

    int port() {
        return server.getLocalPort();
    }

    /** From now on, nothing gets through on the connections that are open. New ones work. */
    void drop() {
        links.forEach(link -> link.dropped = true);
    }

    private static void forward(Socket from, Socket to, Link link) {
        byte[] buffer = new byte[8192];
        try {
            for (int n = from.getInputStream().read(buffer); n >= 0; n = from.getInputStream().read(buffer)) {
                if (!link.dropped) {
                    to.getOutputStream().write(buffer, 0, n);
                }
            }
            if (!link.dropped) {
                to.close();
            }
        } catch (IOException e) {
            // one end is gone
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (Socket socket : sockets) {
            socket.close();
        }
    }
}
