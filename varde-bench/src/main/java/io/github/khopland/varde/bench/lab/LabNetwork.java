package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * The network between one node and Postgres. It can go silent, become slow, cut connections and lose answers, or do so to the
 * connection that listens for notifications alone.
 */
final class LabNetwork implements AutoCloseable {

    private static final byte[] LISTEN = "LISTEN ".getBytes(StandardCharsets.US_ASCII);

    private static final class Link {
        private final Socket client;
        private final Socket target = new Socket();
        private volatile boolean listens;
        private volatile boolean silent;

        Link(Socket client) {
            this.client = client;
        }

        boolean isOpen() {
            return !client.isClosed() && !target.isClosed();
        }

        void close() {
            LabNetwork.close(client);
            LabNetwork.close(target);
        }
    }

    private final ServerSocket server;
    private volatile int postgres;
    private final Set<Link> links = ConcurrentHashMap.newKeySet();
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

    /** Leads new connections to this port. */
    void to(int port) {
        postgres = port;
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
        links.forEach(Link::close);
    }

    /** Cuts the connection that listens. Returns whether there was one. */
    boolean cutListening() throws InterruptedException {
        List<Link> listening = awaitListening();
        listening.forEach(Link::close);
        return !listening.isEmpty();
    }

    /** Holds back what goes over the connection that listens. Returns whether there was one. */
    boolean silenceListening() throws InterruptedException {
        List<Link> listening = awaitListening();
        listening.forEach(link -> link.silent = true);
        return !listening.isEmpty();
    }

    /** A node that has just started, or lost the connection, soon opens one. */
    private List<Link> awaitListening() throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            List<Link> listening = links.stream().filter(link -> link.listens && link.isOpen()).toList();
            if (!listening.isEmpty() || System.nanoTime() > end) {
                return listening;
            }
            Thread.sleep(20);
        }
    }

    void heal() {
        silent = false;
        links.forEach(link -> link.silent = false);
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
        Link link = new Link(client);
        links.add(link);
        try {
            client.setTcpNoDelay(true);
            link.target.setTcpNoDelay(true);
            link.target.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), postgres), 5_000);
        } catch (IOException e) {
            end(link);
            return;
        }
        Thread.ofVirtual().start(() -> pump(link, client, link.target, false));
        Thread.ofVirtual().start(() -> pump(link, link.target, client, true));
    }

    private void pump(Link link, Socket from, Socket to, boolean answers) {
        byte[] buffer = new byte[16 * 1024];
        try {
            InputStream in = from.getInputStream();
            OutputStream out = to.getOutputStream();
            for (int read = in.read(buffer); read >= 0; read = in.read(buffer)) {
                if (!answers && !link.listens && contains(buffer, read, LISTEN)) {
                    link.listens = true;
                }
                while ((silent || link.silent) && link.isOpen()) {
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
            end(link);
        }
    }

    private static boolean contains(byte[] buffer, int length, byte[] wanted) {
        for (int i = 0; i + wanted.length <= length; i++) {
            if (Arrays.equals(buffer, i, i + wanted.length, wanted, 0, wanted.length)) {
                return true;
            }
        }
        return false;
    }

    private void end(Link link) {
        links.remove(link);
        link.close();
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
