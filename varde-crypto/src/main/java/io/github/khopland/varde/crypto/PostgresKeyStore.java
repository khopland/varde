package io.github.khopland.varde.crypto;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

/**
 * Postgres-backed per-subject key store using a real {@code varde.crypto_key} SQL table
 * (optionally wrapped with a master KEK in production; stores 32-byte AES-256 DEKs).
 */
public final class PostgresKeyStore implements KeyProvider {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/crypto/db/V001__varde_crypto.sql";
    private static final SecureRandom RNG = new SecureRandom();

    private final DataSource dataSource;
    private final byte[] hmacSecret;

    public PostgresKeyStore(DataSource dataSource, byte[] hmacSecret) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(hmacSecret, "hmacSecret");
        if (hmacSecret.length < 32) {
            throw new IllegalArgumentException("hmacSecret must be at least 32 bytes");
        }
        this.hmacSecret = hmacSecret.clone();
    }

    public static void migrate(DataSource dataSource) {
        String sql = loadResource();
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
                conn.commit();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde.crypto_key table", e);
        }
    }

    @Override
    public byte[] keyFor(String subjectId) {
        Objects.requireNonNull(subjectId, "subjectId");
        byte[] candidate = new byte[32];
        RNG.nextBytes(candidate);
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement ins = conn.prepareStatement(
                "INSERT INTO varde.crypto_key (subject_id, key_material) VALUES (?, ?) ON CONFLICT (subject_id) DO NOTHING")) {
                ins.setString(1, subjectId);
                ins.setBytes(2, candidate);
                ins.executeUpdate();
            }
            return readKey(conn, subjectId);
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch or create subject key", e);
        }
    }

    @Override
    public byte[] existingKeyFor(String subjectId) {
        Objects.requireNonNull(subjectId, "subjectId");
        try (Connection conn = dataSource.getConnection()) {
            return readKey(conn, subjectId);
        } catch (SQLException e) {
            throw new VardeException("Failed to fetch existing subject key", e);
        }
    }

    @Override
    public byte[] hmacKey() {
        return hmacSecret.clone();
    }

    @Override
    public void shred(String subjectId) {
        Objects.requireNonNull(subjectId, "subjectId");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "INSERT INTO varde.crypto_key (subject_id, key_material, shredded_at) VALUES (?, NULL, now()) "
                     + "ON CONFLICT (subject_id) DO UPDATE SET key_material = NULL, shredded_at = COALESCE(varde.crypto_key.shredded_at, now())")) {
            ps.setString(1, subjectId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new VardeException("Failed to shred subject key", e);
        }
    }

    private static byte[] readKey(Connection conn, String subjectId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT key_material, shredded_at FROM varde.crypto_key WHERE subject_id = ?")) {
            ps.setString(1, subjectId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new SubjectShreddedException(subjectId);
                }
                byte[] material = rs.getBytes(1);
                if (material == null || rs.getTimestamp(2) != null) {
                    throw new SubjectShreddedException(subjectId);
                }
                return material;
            }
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
