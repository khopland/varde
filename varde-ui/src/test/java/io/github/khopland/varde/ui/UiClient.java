package io.github.khopland.varde.ui;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import org.jspecify.annotations.Nullable;

/** A client of one server under test. */
final class UiClient implements AutoCloseable {

    /** The header that tells which user this is. */
    static final String USER = "X-Test-User";

    private final HttpClient http = HttpClient.newHttpClient();
    private final int port;
    private final @Nullable String user;

    UiClient(VardeUiServer server) {
        this(server, null);
    }

    UiClient(VardeUiServer server, @Nullable String user) {
        this.port = server.port();
        this.user = user;
    }

    HttpResponse<String> get(String path) throws Exception {
        return http.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> post(String path) throws Exception {
        return http.send(
            request(path).header("X-Varde-Csrf", "1").POST(HttpRequest.BodyPublishers.noBody()).build(),
            HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> post(String path, String body) throws Exception {
        return http.send(request(path).header("X-Varde-Csrf", "1").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
            HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest.Builder request(String path) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path));
        return user == null ? request : request.header(USER, user);
    }

    /** Sends a request with headers {@link HttpClient} won't let a caller set, and gives the status. */
    int rawStatus(String method, String path, String... headers) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            String request = method + " " + path + " HTTP/1.1\r\n" + String.join("\r\n", headers) + "\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            StringBuilder line = new StringBuilder();
            for (int c = socket.getInputStream().read(); c >= 0 && c != '\r'; c = socket.getInputStream().read()) {
                line.append((char) c);
            }
            return Integer.parseInt(line.toString().split(" ", -1)[1]);
        }
    }

    @Override
    public void close() {
        http.close();
    }
}
