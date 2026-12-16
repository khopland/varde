package io.github.khopland.varde.engine;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * JDBC persistence and Postgres {@code NOTIFY} payload helpers for {@code varde.topic_family_key}.
 *
 * <p>Dynamic topic families use this table as the source of truth for active keys across pods and
 * broadcast {@code ACTIVATE} / {@code DEACTIVATE} notifications over {@link SqlSchema#familyNotifyChannel()}
 * so peer nodes reconcile immediately without waiting for a poll.
 */
public final class TopicFamilySync {

    /** Conservative UTF-8 byte ceiling below PostgreSQL's 8,000-byte {@code NOTIFY} payload limit. */
    public static final int MAX_NOTIFY_PAYLOAD_BYTES = 7900;

    private TopicFamilySync() {}

    /** Cluster-wide key lifecycle event broadcast over {@link SqlSchema#familyNotifyChannel()}. */
    public enum Action {
        ACTIVATE('A'),
        DEACTIVATE('D');

        private final char code;

        Action(char code) {
            this.code = code;
        }

        char code() {
            return code;
        }

        static @Nullable Action fromCode(char c) {
            return switch (c) {
                case 'A' -> ACTIVATE;
                case 'D' -> DEACTIVATE;
                default -> null;
            };
        }
    }

    /** Decoded Postgres {@code NOTIFY} payload for a dynamic topic family key change. */
    public record Notification(long originNodeId, Action action, String familyName, String keyValue) {
        public Notification {
            Objects.requireNonNull(action, "action");
            validatePart("familyName", familyName);
            validatePart("keyValue", keyValue);
        }
    }

    /**
     * Inserts {@code (familyName, keyValue)} as active in {@code varde.topic_family_key} only if no
     * row exists yet. Existing rows (including explicitly deactivated keys) are left unchanged.
     *
     * @return {@code true} if a new active row was inserted
     */
    public static boolean seedActive(Connection conn, String familyName, String keyValue) throws SQLException {
        validatePart("familyName", familyName);
        validatePart("keyValue", keyValue);
        String sql = """
            INSERT INTO varde.topic_family_key (family_name, key_value, active, updated_at)
            VALUES (?, ?, true, now())
            ON CONFLICT (family_name, key_value) DO NOTHING
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, familyName);
            ps.setString(2, keyValue);
            return ps.executeUpdate() > 0;
        }
    }

    /**
     * Upserts {@code (familyName, keyValue)} as active in {@code varde.topic_family_key}.
     *
     * @return {@code true} if the key was newly inserted or transitioned from inactive to active
     */
    public static boolean activate(Connection conn, String familyName, String keyValue) throws SQLException {
        validatePart("familyName", familyName);
        validatePart("keyValue", keyValue);
        String sql = """
            INSERT INTO varde.topic_family_key (family_name, key_value, active, updated_at)
            VALUES (?, ?, true, now())
            ON CONFLICT (family_name, key_value) DO UPDATE
                SET active = true,
                    updated_at = now()
                WHERE varde.topic_family_key.active = false
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, familyName);
            ps.setString(2, keyValue);
            return ps.executeUpdate() > 0;
        }
    }

    /**
     * Marks {@code (familyName, keyValue)} as inactive in {@code varde.topic_family_key}.
     *
     * @return {@code true} if an active key was deactivated
     */
    public static boolean deactivate(Connection conn, String familyName, String keyValue) throws SQLException {
        validatePart("familyName", familyName);
        validatePart("keyValue", keyValue);
        String sql = """
            UPDATE varde.topic_family_key
            SET active = false,
                updated_at = now()
            WHERE family_name = ? AND key_value = ? AND active = true
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, familyName);
            ps.setString(2, keyValue);
            return ps.executeUpdate() > 0;
        }
    }

    /** Returns all currently active keys for {@code familyName}, ordered lexicographically. */
    public static Set<String> listActiveKeys(Connection conn, String familyName) throws SQLException {
        validatePart("familyName", familyName);
        String sql = """
            SELECT key_value
            FROM varde.topic_family_key
            WHERE family_name = ? AND active = true
            ORDER BY key_value
            """;
        Set<String> keys = new LinkedHashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, familyName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString(1));
                }
            }
        }
        return keys;
    }

    /** Returns all currently active keys across all families, grouped by family name. */
    public static Map<String, Set<String>> listAllActiveKeys(Connection conn) throws SQLException {
        String sql = """
            SELECT family_name, key_value
            FROM varde.topic_family_key
            WHERE active = true
            ORDER BY family_name, key_value
            """;
        Map<String, Set<String>> byFamily = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                byFamily.computeIfAbsent(rs.getString(1), _ -> new LinkedHashSet<>()).add(rs.getString(2));
            }
        }
        return byFamily;
    }

    /**
     * Encodes a family change notification in a lossless, delimiter-safe wire format:
     * {@code <originNodeId>:<A|D>:<familyNameLength>:<familyName>:<keyValue>}.
     */
    public static String encode(long originNodeId, Action action, String familyName, String keyValue) {
        Objects.requireNonNull(action, "action");
        validatePart("familyName", familyName);
        validatePart("keyValue", keyValue);
        String payload = originNodeId + ":" + action.code() + ":" + familyName.length() + ":" + familyName + ":" + keyValue;
        int bytes = payload.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_NOTIFY_PAYLOAD_BYTES) {
            throw new IllegalArgumentException(
                "Topic family NOTIFY payload exceeds " + MAX_NOTIFY_PAYLOAD_BYTES + " UTF-8 bytes (" + bytes + ")");
        }
        return payload;
    }

    /** Decodes a notification payload produced by {@link #encode}, or returns {@code null} if malformed. */
    public static @Nullable Notification decode(@Nullable String payload) {
        if (payload == null || payload.isEmpty()) {
            return null;
        }
        int sep1 = payload.indexOf(':');
        if (sep1 <= 0) {
            return null;
        }
        int sep2 = payload.indexOf(':', sep1 + 1);
        if (sep2 != sep1 + 2) {
            return null;
        }
        int sep3 = payload.indexOf(':', sep2 + 1);
        if (sep3 <= sep2 + 1) {
            return null;
        }
        try {
            long originNodeId = Long.parseLong(payload.substring(0, sep1));
            Action action = Action.fromCode(payload.charAt(sep1 + 1));
            if (action == null) {
                return null;
            }
            int familyLen = Integer.parseInt(payload.substring(sep2 + 1, sep3));
            if (familyLen <= 0) {
                return null;
            }
            int familyStart = sep3 + 1;
            int familyEnd = familyStart + familyLen;
            if (familyEnd >= payload.length() || payload.charAt(familyEnd) != ':') {
                return null;
            }
            String familyName = payload.substring(familyStart, familyEnd);
            String keyValue = payload.substring(familyEnd + 1);
            if (familyName.isBlank() || keyValue.isBlank()) {
                return null;
            }
            return new Notification(originNodeId, action, familyName, keyValue);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    /** Publishes a {@code pg_notify} message on {@code channel} using the given connection. */
    public static void sendNotify(
        Connection conn,
        String channel,
        long originNodeId,
        Action action,
        String familyName,
        String keyValue
    ) throws SQLException {
        Objects.requireNonNull(conn, "conn");
        Objects.requireNonNull(channel, "channel");
        String payload = encode(originNodeId, action, familyName, keyValue);
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, ?)")) {
            ps.setString(1, channel);
            ps.setString(2, payload);
            ps.execute();
        }
    }

    private static void validatePart(String label, String value) {
        Objects.requireNonNull(value, label);
        if (value.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
    }
}
