package io.github.khopland.varde.feed.web;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

record HttpByteLog(URI address, Http http) implements ByteLog {

    private static final Pattern CONTENT_RANGE = Pattern.compile("bytes\\s+(?:(\\d{1,18})-\\d+|\\*)/(\\d{1,18}|\\*)");

    @Override
    public void close() {
        http.close();
    }

    @Override
    public byte[] read(long offset, int max) throws Exception {
        HttpResponse<InputStream> response = range(offset, offset + max - 1);
        try (InputStream in = response.body()) {
            switch (response.statusCode()) {
                case 206 -> {
                    if (contentRange(response, 1) != offset) {
                        throw new IOException("GET " + Http.safe(address) + " sent another range than the one from " + offset);
                    }
                }
                case 416 -> {
                    if (offset > contentRange(response, 2)) {
                        throw FileLog.pastTheEnd(offset, this);
                    }
                    return new byte[0];
                }
                case 200 -> {
                    try {
                        in.skipNBytes(offset);
                    } catch (EOFException e) {
                        throw FileLog.pastTheEnd(offset, this);
                    }
                    return in.readNBytes(max);
                }
                default -> {}
            }
            return http.body(response, max, 206);
        }
    }

    @Override
    public long length() throws Exception {
        HttpResponse<InputStream> response = range(0, 0);
        response.body().close();
        long length = switch (response.statusCode()) {
            case 206, 416 -> contentRange(response, 2);
            case 200 -> response.headers().firstValueAsLong("Content-Length").orElse(Long.MAX_VALUE);
            default -> Long.MAX_VALUE;
        };
        if (length == Long.MAX_VALUE) {
            throw new IOException("GET " + Http.safe(address) + " answered " + response.statusCode() + " without saying how long it is");
        }
        return length;
    }

    private HttpResponse<InputStream> range(long from, long to) throws IOException, InterruptedException {
        return http.get(address, Map.of("Range", "bytes=" + from + "-" + to, "Cache-Control", "no-cache"));
    }

    /** Where the range sent starts (1), or how long the log is (2); the largest number if the server doesn't say. */
    private static long contentRange(HttpResponse<?> response, int group) throws IOException {
        String header = response.headers().firstValue("Content-Range").orElse("");
        Matcher matcher = CONTENT_RANGE.matcher(header.strip());
        if (!matcher.matches()) {
            throw new IOException("Not a Content-Range: '" + header + "'");
        }
        String number = matcher.group(group);
        return number == null || number.equals("*") ? Long.MAX_VALUE : Long.parseLong(number);
    }

    @Override
    public String toString() {
        return "Log " + Http.safe(address);
    }
}
