package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

/** The network between one node and Postgres. It can go silent, become slow, cut connections and lose answers. */
final class LabNetwork implements AutoCloseable {

    private final ServerSocket server;
    private final int postgres;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile boolean silent;
    private volatile int delayMs;
    private volatile double loss;

    LabNetwork(int postgres) throws IOException {
        this.postgres = postgres;
        this.server = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().name("lab-network").start(this::accept);
    }

    int port() {
        return server.getLocalPort();
    }

    /** Holds back everything both ways, as a network does that drops packets. What is held back arrives late. */
    void silent(boolean silent) {
        this.silent = silent;
    }

    void delay(int ms) {
        this.delayMs = ms;
    }

    /** With this probability, Postgres does what it is asked but the connection breaks before its answer is through. */
    void loseAnswers(double probability) {
        this.loss = probability;
    }

    void cut() {
        sockets.forEach(LabNetwork::close);
    }

    void heal() {
        silent = false;
        delayMs = 0;
        loss = 0;
    }

    private void accept() {
        while (!server.isClosed()) {
            try {
                Socket client = server.accept();
                Thread.ofVirtual().start(() -> connect(client));
            } catch (IOException e) {
                // Closed, or a client that is gone already
            }
        }
    }

    private void connect(Socket client) {
        Socket target = new Socket();
        sockets.add(client);
        sockets.add(target);
        try {
            client.setTcpNoDelay(true);
            target.setTcpNoDelay(true);
            target.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), postgres), 5_000);
        } catch (IOException e) {
            end(client, target);
            return;
        }
        Thread.ofVirtual().start(() -> pump(client, target, false));
        Thread.ofVirtual().start(() -> pump(target, client, true));
    }

    private void pump(Socket from, Socket to, boolean answers) {
        byte[] buffer = new byte[16 * 1024];
        try {
            InputStream in = from.getInputStream();
            OutputStream out = to.getOutputStream();
            for (int read = in.read(buffer); read >= 0; read = in.read(buffer)) {
                while (silent && !from.isClosed() && !to.isClosed()) {
                    Thread.sleep(5);
                }
                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
                if (answers && loss > 0 && ThreadLocalRandom.current().nextDouble() < loss) {
                    break;
                }
                out.write(buffer, 0, read);
                out.flush();
            }
        } catch (IOException | InterruptedException e) {
            // One end is gone
        } finally {
            end(from, to);
        }
    }

    private void end(Socket one, Socket other) {
        sockets.remove(one);
        sockets.remove(other);
        close(one);
        close(other);
    }

    private static void close(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // It is closed, one way or the other
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        cut();
    }
}
