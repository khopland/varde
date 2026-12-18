package io.github.khopland.varde.ui;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * The names a {@link VardeUiServer} answers to. A browser tricked into calling it, by DNS rebinding or
 * from another site, gives a {@code Host} or {@code Origin} that isn't one of them.
 *
 * <p>These are the host it is bound to, with the port it is bound to; the loopback names, with that port,
 * if it is bound to loopback or to every interface; and the hosts the application allows, with any port
 * unless one is given.
 */
final class UiHosts {

    private static final Pattern IPV4 = Pattern.compile("\\d{1,3}(\\.\\d{1,3}){3}");
    private static final Pattern NAME = Pattern.compile("[a-z0-9_]([a-z0-9_.-]*[a-z0-9_])?");
    private static final int NO_PORT = -1;
    // IPv6 addresses as InetAddress writes them
    private static final Set<String> LOOPBACK_HOSTS = Set.of("localhost", "127.0.0.1", "[0:0:0:0:0:0:0:1]");
    private static final Set<String> WILDCARD_HOSTS = Set.of("0.0.0.0", "[0:0:0:0:0:0:0:0]");

    /** A host in one spelling, IPv6 addresses in brackets, and its port or {@link #NO_PORT}. */
    private record Authority(String host, int port) {}

    private final Set<String> ownHosts;
    private final List<Authority> allowed;

    UiHosts(String configuredHost, Collection<String> allowedHosts) {
        Set<String> own = new HashSet<>();
        boolean wildcard = isWildcard(configuredHost);
        Authority configured = parse(configuredHost, true);
        if (configured != null && !wildcard) {
            own.add(configured.host());
        }
        if (wildcard || UiHttp.isLoopbackHost(configuredHost)) {
            own.addAll(LOOPBACK_HOSTS);
        }
        this.ownHosts = Set.copyOf(own);
        List<Authority> entries = new ArrayList<>();
        for (String entry : allowedHosts) {
            entries.add(parseAllowed(entry));
        }
        this.allowed = List.copyOf(entries);
    }

    /** Whether the host stands for every interface, and so is no name a client can ask for. */
    static boolean isWildcard(String host) {
        Authority authority = parse(host, true);
        return authority != null && WILDCARD_HOSTS.contains(authority.host());
    }

    private static Authority parseAllowed(String entry) {
        Authority authority = parse(entry, true);
        if (authority == null) {
            throw new IllegalArgumentException("Not a host, or host:port: '" + entry
                + "'; give it as a browser shows it, without a scheme, path or wildcard");
        }
        return authority;
    }

    /** Checks an allowed host when it is configured rather than when the server is built. */
    static void check(String entry) {
        parseAllowed(entry);
    }

    boolean allowsHost(@Nullable String header, int boundPort) {
        Authority authority = header == null ? null : parse(header, false);
        return authority != null && allows(authority, boundPort, NO_PORT);
    }

    /** Whether a request from a page of this origin may go on; one that names no origin may. */
    boolean allowsOrigin(@Nullable String header, int boundPort) {
        if (header == null || header.isBlank()) {
            return true;
        }
        URI uri;
        try {
            uri = URI.create(header.strip());
        } catch (IllegalArgumentException e) {
            return false;
        }
        int defaultPort;
        if ("https".equalsIgnoreCase(uri.getScheme())) {
            defaultPort = 443;
        } else if ("http".equalsIgnoreCase(uri.getScheme())) {
            defaultPort = 80;
        } else {
            return false;
        }
        Authority authority = uri.getRawAuthority() == null ? null : parse(uri.getRawAuthority(), false);
        return authority != null && allows(authority, boundPort, defaultPort);
    }

    private boolean allows(Authority asked, int boundPort, int defaultPort) {
        if (ownHosts.contains(asked.host()) && portMatches(asked, boundPort, defaultPort)) {
            return true;
        }
        for (Authority entry : allowed) {
            if (entry.host().equals(asked.host())
                && (entry.port() == NO_PORT || portMatches(asked, entry.port(), defaultPort))) {
                return true;
            }
        }
        return false;
    }

    /** A port left out is the scheme's, which a {@code Host} header doesn't tell. */
    private static boolean portMatches(Authority asked, int expected, int defaultPort) {
        if (asked.port() != NO_PORT) {
            return asked.port() == expected;
        }
        return defaultPort == NO_PORT ? expected == 80 || expected == 443 : expected == defaultPort;
    }

    /**
     * Reads {@code host[:port]} as RFC 3986 writes it, so an IPv6 address needs brackets unless
     * {@code bareIpv6}; null if it is something else.
     */
    private static @Nullable Authority parse(String raw, boolean bareIpv6) {
        String text = raw.strip().toLowerCase(Locale.ROOT);
        String host;
        String rest;
        if (text.startsWith("[")) {
            int close = text.indexOf(']');
            if (close < 0) {
                return null;
            }
            host = ipv6(text.substring(1, close));
            rest = text.substring(close + 1);
        } else {
            int colon = text.indexOf(':');
            if (colon != text.lastIndexOf(':')) {
                host = bareIpv6 ? ipv6(text) : null;
                rest = "";
            } else {
                host = name(colon < 0 ? text : text.substring(0, colon));
                rest = colon < 0 ? "" : text.substring(colon);
            }
        }
        if (host == null) {
            return null;
        }
        if (rest.isEmpty() || rest.equals(":")) {
            return new Authority(host, NO_PORT);
        }
        if (!rest.matches(":\\d{1,5}")) {
            return null;
        }
        int port = Integer.parseInt(rest.substring(1));
        return port < 1 || port > 65_535 ? null : new Authority(host, port);
    }

    private static @Nullable String name(String text) {
        String name = text.endsWith(".") ? text.substring(0, text.length() - 1) : text;
        if (IPV4.matcher(name).matches()) {
            return literal(name);
        }
        return NAME.matcher(name).matches() ? name : null;
    }

    private static @Nullable String ipv6(String text) {
        int zone = text.indexOf('%');
        String address = zone < 0 ? text : text.substring(0, zone);
        return address.indexOf(':') < 0 ? null : literal(address);
    }

    private static @Nullable String literal(String text) {
        try {
            InetAddress address = InetAddress.ofLiteral(text);
            return address instanceof Inet6Address ? "[" + address.getHostAddress().replaceFirst("%.*", "") + "]"
                : address.getHostAddress();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
