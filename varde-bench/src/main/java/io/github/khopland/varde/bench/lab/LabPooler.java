package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;

/** A PgBouncer of the lab's own in transaction mode, between the nodes and Postgres. */
final class LabPooler implements AutoCloseable {

    private final Process process;
    private final int port;

    private LabPooler(Process process, int port) {
        this.process = process;
        this.port = port;
    }

    static LabPooler start(String program, Path dir, int postgres) throws IOException {
        int port;
        try (ServerSocket free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = free.getLocalPort();
        }
        Path config = dir.resolve("pgbouncer.ini");
        // By itself it waits 15 seconds before it tries again to reach a Postgres that has crashed
        Files.writeString(config, """
            [databases]
            postgres = host=127.0.0.1 port=%d user=postgres
            [pgbouncer]
            listen_addr = 127.0.0.1
            listen_port = %d
            unix_socket_dir =
            auth_type = any
            pool_mode = transaction
            max_client_conn = 500
            default_pool_size = 20
            max_prepared_statements = 500
            server_login_retry = 1
            """.formatted(postgres, port));
        return new LabPooler(new ProcessBuilder(program, config.toString()).redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("pgbouncer.log").toFile())).start(), port);
    }

    int port() {
        return port;
    }

    boolean isUp() {
        return process.isAlive();
    }

    @Override
    public void close() {
        process.destroy();
    }
}
