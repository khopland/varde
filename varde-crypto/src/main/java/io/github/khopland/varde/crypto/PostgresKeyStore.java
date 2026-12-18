package io.github.khopland.varde.crypto;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Base64;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Postgres-backed per-subject key store using {@code varde.crypto_key}.
 *
 * <p>Security properties:
 * <ul>
 *   <li>Raw {@code subjectId}s are never stored in Postgres; only {@code HMAC-SHA256(subjectHashKey, subjectId)}
 *       is persisted as {@code subject_hash}.</li>
 *   <li>Every 32-byte AES-256 DEK is wrapped with an external {@link KeyWrapper} (KEK) before hitting Postgres.</li>
 *   <li>Per-subject tokenization keys are derived from version 1 of the subject's DEK, so {@link #shred(String)}
 *       irreversibly destroys both payload decryption and identifier tokenization.</li>
 *   <li>Physical erasure of historical WAL/PITR copies completes once the Postgres backup/WAL retention window expires.</li>
 * </ul>
 */
public final class PostgresKeyStore implements KeyProvider {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/crypto/db/V001__varde_crypto.sql";
    /** A shredded row wins over any key, so one query answers both "shredded?" and "which key?". */
    private static final String READ_ACTIVE = """
        SELECT key_version, kek_id, wrapped_key, shredded_at
          FROM varde.crypto_key
         WHERE subject_hash = ?
         ORDER BY (shredded_at IS NOT NULL) DESC, key_version DESC
         LIMIT 1
        """;
    private static final String READ_VERSION = """
        SELECT key_version, kek_id, wrapped_key, shredded_at
          FROM varde.crypto_key
         WHERE subject_hash = ? AND (key_version = ? OR shredded_at IS NOT NULL)
         ORDER BY (shredded_at IS NOT NULL) DESC
         LIMIT 1
        """;
    /** One per thread: a shared instance serializes every caller on its monitor. */
    private static final ThreadLocal<SecureRandom> RNG = ThreadLocal.withInitial(SecureRandom::new);
    private static final byte[] TOKEN_DERIVATION_CONTEXT = "varde:tok-key:v1".getBytes(StandardCharsets.UTF_8);

    private final DataSource dataSource;
    private final KeyWrapper keyWrapper;
    private final byte[] subjectHashKey;

    public PostgresKeyStore(DataSource dataSource, KeyWrapper keyWrapper, byte[] subjectHashKey) {
        this(dataSource, keyWrapper, subjectHashKey, "varde");
    }

    /** Keys in {@code schema}'s {@code crypto_key} table: use the schema of the {@code Varde} engine. */
    public PostgresKeyStore(DataSource dataSource, KeyWrapper keyWrapper, byte[] subjectHashKey, String schema) {
        this.dataSource = Varde.schemaDataSource(dataSource, schema);
        this.keyWrapper = Objects.requireNonNull(keyWrapper, "keyWrapper");
        Objects.requireNonNull(subjectHashKey, "subjectHashKey");
        if (subjectHashKey.length < 32) {
            throw new IllegalArgumentException("subjectHashKey must be at least 32 bytes");
        }
        this.subjectHashKey = subjectHashKey.clone();
    }

    public static void migrate(DataSource dataSource) {
        migrate(dataSource, "varde");
    }

    /** Creates the {@code crypto_key} table in {@code schema}. */
    public static void migrate(DataSource dataSource, String schema) {
        String sql = loadResource();
        try (Connection conn = Varde.schemaDataSource(dataSource, schema).getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(1003, 20)");
                st.execute(sql);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde.crypto_key table", e);
        }
    }

    /** Computes the pseudonymous {@code subject_hash} stored in Postgres and envelope headers. */
    public String subjectHash(String subjectId) {
        Objects.requireNonNull(subjectId, "subjectId");
        return hmacBase64Url(subjectHashKey, "varde:subj:v1:" + subjectId);
    }

    /**
     * {@inheritDoc}
     *
     * <p>An existing key costs one read. Only a subject's first use takes the per-subject lock that {@link #rotate}
     * and {@link #shred} hold, so a subject can never end up with a live key next to its tombstone.
     */
    @Override
    public SubjectKey activeKeyFor(String subjectId) {
        String hash = subjectHash(subjectId);
        StoredKey stored;
        try (Connection conn = dataSource.getConnection()) {
            stored = readActive(conn, hash);
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch subject key", e);
        }
        if (stored == null) {
            return provision(hash);
        }
        return new SubjectKey(hash, stored.version(), unwrap(hash, stored));
    }

    private SubjectKey provision(String hash) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                lockSubject(conn, hash);
                // Another caller may have created, rotated or shredded the subject before this one got the lock.
                StoredKey stored = readActive(conn, hash);
                SubjectKey key = stored != null
                    ? new SubjectKey(hash, stored.version(), unwrap(hash, stored))
                    : insertNewKey(conn, hash, 1);
                conn.commit();
                return key;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to create subject key", e);
        }
    }

    @Override
    public byte[] keyForHash(String subjectHash, int keyVersion) {
        Objects.requireNonNull(subjectHash, "subjectHash");
        if (keyVersion < 1) {
            throw new IllegalArgumentException("keyVersion must be >= 1");
        }
        StoredKey stored;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(READ_VERSION)) {
            ps.setString(1, subjectHash);
            ps.setInt(2, keyVersion);
            stored = readKey(ps);
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch existing subject key", e);
        }
        if (stored == null) {
            throw new SubjectShreddedException(subjectHash);
        }
        return unwrap(subjectHash, stored);
    }

    @Override
    public byte[] tokenizationKeyFor(String subjectId) {
        return tokenizationKeyFor(subjectId, activeKeyFor(subjectId));
    }

    @Override
    public byte[] tokenizationKeyFor(String subjectId, SubjectKey active) {
        byte[] v1Dek = active.keyVersion() == 1
            ? active.aesKey()
            : keyForHash(active.subjectHash(), 1);
        try {
            return hmacBytes(v1Dek, TOKEN_DERIVATION_CONTEXT);
        } finally {
            if (active.keyVersion() == 1) {
                // This method's own copy; a wrapper may cache what it unwraps, so that array is left alone.
                Arrays.fill(v1Dek, (byte) 0);
            }
        }
    }

    @Override
    public SubjectKey rotate(String subjectId) {
        String hash = subjectHash(subjectId);
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                lockSubject(conn, hash);
                StoredKey latest = readActive(conn, hash);
                if (latest != null && latest.shredded()) {
                    throw new SubjectShreddedException(hash);
                }
                int nextVersion = latest == null ? 1 : latest.version() + 1;
                SubjectKey rotated = insertNewKey(conn, hash, nextVersion);
                conn.commit();
                return rotated;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to rotate subject key", e);
        }
    }

    @Override
    public void shred(String subjectId) {
        String hash = subjectHash(subjectId);
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                lockSubject(conn, hash);
                try (PreparedStatement upd = conn.prepareStatement(
                    "UPDATE varde.crypto_key SET wrapped_key = NULL, kek_id = NULL, "
                        + "shredded_at = COALESCE(shredded_at, now()) WHERE subject_hash = ?")) {
                    upd.setString(1, hash);
                    upd.executeUpdate();
                }
                try (PreparedStatement tomb = conn.prepareStatement(
                    "INSERT INTO varde.crypto_key (subject_hash, key_version, kek_id, wrapped_key, shredded_at) "
                        + "VALUES (?, 0, NULL, NULL, now()) ON CONFLICT (subject_hash, key_version) DO NOTHING")) {
                    tomb.setString(1, hash);
                    tomb.executeUpdate();
                }
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to shred subject key", e);
        }
    }

    /** The newest live key, or null for a subject never seen. The caller decides whether to create one. */
    private static @Nullable StoredKey readActive(Connection conn, String hash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(READ_ACTIVE)) {
            ps.setString(1, hash);
            return readKey(ps);
        }
    }

    private static @Nullable StoredKey readKey(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                return null;
            }
            return new StoredKey(rs.getInt(1), rs.getString(2), rs.getBytes(3), rs.getTimestamp(4) != null);
        }
    }

    /** Runs after the read's connection is back in the pool where possible: unwrapping may call a remote KMS. */
    private byte[] unwrap(String hash, StoredKey stored) {
        String kekId = stored.kekId();
        byte[] wrapped = stored.wrappedKey();
        if (stored.shredded() || kekId == null || wrapped == null) {
            throw new SubjectShreddedException(hash);
        }
        return keyWrapper.unwrap(kekId, hash, stored.version(), wrapped);
    }

    /** Generates, wraps and stores one key. The caller holds the subject's lock, so the version cannot be taken. */
    private SubjectKey insertNewKey(Connection conn, String hash, int version) throws SQLException {
        byte[] dek = new byte[32];
        try {
            RNG.get().nextBytes(dek);
            String kekId = keyWrapper.activeKekId();
            byte[] wrapped = keyWrapper.wrap(kekId, hash, version, dek);
            try (PreparedStatement ins = conn.prepareStatement(
                "INSERT INTO varde.crypto_key (subject_hash, key_version, kek_id, wrapped_key) VALUES (?, ?, ?, ?)")) {
                ins.setString(1, hash);
                ins.setInt(2, version);
                ins.setString(3, kekId);
                ins.setBytes(4, wrapped);
                ins.executeUpdate();
            }
            return new SubjectKey(hash, version, dek);
        } finally {
            Arrays.fill(dek, (byte) 0);
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    private record StoredKey(int version, @Nullable String kekId, byte @Nullable [] wrappedKey, boolean shredded) {}

    private static void lockSubject(Connection conn, String hash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_xact_lock(1003, hashtext(?))")) {
            ps.setString(1, hash);
            ps.execute();
        }
    }

    private static String hmacBase64Url(byte[] key, String input) {
        byte[] digest = hmacBytes(key, input.getBytes(StandardCharsets.UTF_8));
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    }

    private static byte[] hmacBytes(byte[] key, byte[] input) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(input);
        } catch (GeneralSecurityException e) {
            throw new VardeException("HMAC-SHA256 computation failed", e);
        }
    }

    private static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            if (!conn.isClosed()) {
                conn.rollback();
            }
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static void restoreAutoCommit(Connection conn, boolean prevAuto) throws SQLException {
        if (!conn.isClosed()) {
            conn.setAutoCommit(prevAuto);
        }
    }

    private static String loadResource() {
        try (InputStream in = PostgresKeyStore.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing SQL resource: " + SCHEMA_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read crypto SQL resource", e);
        }
    }
}
