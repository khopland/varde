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
import java.util.Base64;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;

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
    private static final SecureRandom RNG = new SecureRandom();
    private static final byte[] TOKEN_DERIVATION_CONTEXT = "varde:tok-key:v1".getBytes(StandardCharsets.UTF_8);

    private final DataSource dataSource;
    private final KeyWrapper keyWrapper;
    private final byte[] subjectHashKey;

    public PostgresKeyStore(DataSource dataSource, KeyWrapper keyWrapper, byte[] subjectHashKey) {
        this(dataSource, keyWrapper, subjectHashKey, SqlSchema.DEFAULT_NAME);
    }

    /** Keys in {@code schema}'s {@code crypto_key} table: use the schema of the {@code Varde} engine. */
    public PostgresKeyStore(DataSource dataSource, KeyWrapper keyWrapper, byte[] subjectHashKey, String schema) {
        this.dataSource = SqlSchema.of(schema).wrap(Objects.requireNonNull(dataSource, "dataSource"));
        this.keyWrapper = Objects.requireNonNull(keyWrapper, "keyWrapper");
        Objects.requireNonNull(subjectHashKey, "subjectHashKey");
        if (subjectHashKey.length < 32) {
            throw new IllegalArgumentException("subjectHashKey must be at least 32 bytes");
        }
        this.subjectHashKey = subjectHashKey.clone();
    }

    public static void migrate(DataSource dataSource) {
        migrate(dataSource, SqlSchema.DEFAULT_NAME);
    }

    /** Creates the {@code crypto_key} table in {@code schema}. */
    public static void migrate(DataSource dataSource, String schema) {
        String sql = loadResource();
        try (Connection conn = SqlSchema.of(schema).wrap(dataSource).getConnection()) {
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

    @Override
    public SubjectKey activeKeyFor(String subjectId) {
        String hash = subjectHash(subjectId);
        byte[] candidateDek = new byte[32];
        RNG.nextBytes(candidateDek);
        String kekId = keyWrapper.activeKekId();
        byte[] wrappedCandidate = keyWrapper.wrap(kekId, hash, 1, candidateDek);

        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ins = conn.prepareStatement("""
                    INSERT INTO varde.crypto_key (subject_hash, key_version, kek_id, wrapped_key)
                    SELECT ?, 1, ?, ?
                    WHERE NOT EXISTS (SELECT 1 FROM varde.crypto_key WHERE subject_hash = ?)
                    ON CONFLICT (subject_hash, key_version) DO NOTHING
                    """)) {
                    ins.setString(1, hash);
                    ins.setString(2, kekId);
                    ins.setBytes(3, wrappedCandidate);
                    ins.setString(4, hash);
                    ins.executeUpdate();
                }
                SubjectKey key = readLatestKey(conn, hash);
                conn.commit();
                return key;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch or create subject key", e);
        }
    }

    @Override
    public byte[] keyForHash(String subjectHash, int keyVersion) {
        Objects.requireNonNull(subjectHash, "subjectHash");
        if (keyVersion < 1) {
            throw new IllegalArgumentException("keyVersion must be >= 1");
        }
        try (Connection conn = dataSource.getConnection()) {
            return readKeyVersion(conn, subjectHash, keyVersion);
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch existing subject key", e);
        }
    }

    @Override
    public byte[] tokenizationKeyFor(String subjectId) {
        SubjectKey active = activeKeyFor(subjectId);
        byte[] v1Dek = active.keyVersion() == 1
            ? active.aesKey()
            : keyForHash(active.subjectHash(), 1);
        return hmacBytes(v1Dek, TOKEN_DERIVATION_CONTEXT);
    }

    @Override
    public SubjectKey rotate(String subjectId) {
        String hash = subjectHash(subjectId);
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                lockSubject(conn, hash);
                if (isShredded(conn, hash)) {
                    throw new SubjectShreddedException(hash);
                }
                int nextVersion;
                try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COALESCE(max(key_version), 0) + 1 FROM varde.crypto_key WHERE subject_hash = ?")) {
                    ps.setString(1, hash);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        nextVersion = rs.getInt(1);
                    }
                }
                byte[] newDek = new byte[32];
                RNG.nextBytes(newDek);
                String kekId = keyWrapper.activeKekId();
                byte[] wrapped = keyWrapper.wrap(kekId, hash, nextVersion, newDek);
                try (PreparedStatement ins = conn.prepareStatement(
                    "INSERT INTO varde.crypto_key (subject_hash, key_version, kek_id, wrapped_key) VALUES (?, ?, ?, ?)")) {
                    ins.setString(1, hash);
                    ins.setInt(2, nextVersion);
                    ins.setString(3, kekId);
                    ins.setBytes(4, wrapped);
                    ins.executeUpdate();
                }
                conn.commit();
                return new SubjectKey(hash, nextVersion, newDek);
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

    private SubjectKey readLatestKey(Connection conn, String hash) throws SQLException {
        if (isShredded(conn, hash)) {
            throw new SubjectShreddedException(hash);
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT key_version, kek_id, wrapped_key FROM varde.crypto_key "
                + "WHERE subject_hash = ? AND shredded_at IS NULL ORDER BY key_version DESC LIMIT 1")) {
            ps.setString(1, hash);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new SubjectShreddedException(hash);
                }
                int version = rs.getInt(1);
                String kekId = rs.getString(2);
                byte[] wrapped = rs.getBytes(3);
                if (kekId == null || wrapped == null) {
                    throw new SubjectShreddedException(hash);
                }
                byte[] dek = keyWrapper.unwrap(kekId, hash, version, wrapped);
                return new SubjectKey(hash, version, dek);
            }
        }
    }

    private byte[] readKeyVersion(Connection conn, String hash, int keyVersion) throws SQLException {
        if (isShredded(conn, hash)) {
            throw new SubjectShreddedException(hash);
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT kek_id, wrapped_key, shredded_at FROM varde.crypto_key WHERE subject_hash = ? AND key_version = ?")) {
            ps.setString(1, hash);
            ps.setInt(2, keyVersion);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new SubjectShreddedException(hash);
                }
                String kekId = rs.getString(1);
                byte[] wrapped = rs.getBytes(2);
                if (kekId == null || wrapped == null || rs.getTimestamp(3) != null) {
                    throw new SubjectShreddedException(hash);
                }
                return keyWrapper.unwrap(kekId, hash, keyVersion, wrapped);
            }
        }
    }

    private static boolean isShredded(Connection conn, String hash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT 1 FROM varde.crypto_key WHERE subject_hash = ? AND shredded_at IS NOT NULL LIMIT 1")) {
            ps.setString(1, hash);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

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
