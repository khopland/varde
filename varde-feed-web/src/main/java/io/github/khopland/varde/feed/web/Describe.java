package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

/** Sources' descriptions: where they read, without secrets. */
final class Describe {

    /** How many places a description names, in order, before "and N more". */
    private static final int NAMED = 2;

    private Describe() {
    }

    /** {@code Feed https://example.com/atom}, or {@code Feeds a, b and 3 more}: without credentials, queries or fragments. */
    static String uris(String one, String many, Collection<URI> uris) {
        return list(one, many, uris.stream().map(Describe::safe).distinct().sorted().toList());
    }

    /** {@code File /var/log/orders.log}, or {@code Files a, b and 3 more}. */
    static String files(Collection<Path> files) {
        return list("File", "Files", files.stream().map(Path::toString).distinct().sorted().toList());
    }

    private static String list(String one, String many, List<String> places) {
        if (places.size() == 1) {
            return one + " " + places.getFirst();
        }
        String named = places.stream().limit(NAMED).collect(Collectors.joining(", "));
        return many + " " + named + (places.size() > NAMED ? " and " + (places.size() - NAMED) + " more" : "");
    }

    /** The URI without user info, query or fragment, which may hold credentials. */
    static String safe(URI uri) {
        try {
            return new URI(uri.getScheme(), null, uri.getHost(), uri.getPort(), uri.getPath(), null, null).toString();
        } catch (URISyntaxException e) {
            return String.valueOf(uri.getHost());
        }
    }
}
