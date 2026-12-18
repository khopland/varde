package io.github.khopland.varde.crypto;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import io.github.khopland.varde.VardeException;

/**
 * Wraps and unwraps per-subject 32-byte AES-256 DEKs with an external Key Encryption Key (KEK)
 * held outside Postgres (e.g., KMS, Vault, or environment secret) so DB dumps and WAL archives
 * never contain plaintext DEKs.
 */
public interface KeyWrapper {

    /** Returns the identifier of the active KEK used for wrapping newly generated DEKs. */
    String activeKekId();

    /** Wraps a 32-byte plaintext DEK bound to {@code subjectHash} and {@code keyVersion}. */
    byte[] wrap(String kekId, String subjectHash, int keyVersion, byte[] plainDek);

    /** Unwraps a wrapped DEK previously created with {@code kekId}. */
    byte[] unwrap(String kekId, String subjectHash, int keyVersion, byte[] wrappedDek);

    /** Creates an AES-256-GCM key wrapper with a single 32-byte KEK (id {@code "kek-1"}). */
    static KeyWrapper aesGcm(byte[] kekBytes) {
        return aesGcm("kek-1", Map.of("kek-1", kekBytes));
    }

    /** Creates an AES-256-GCM key wrapper supporting multiple KEKs for seamless KEK rotation. */
    static KeyWrapper aesGcm(String activeKekId, Map<String, byte[]> keks) {
        return new AesGcmKeyWrapper(activeKekId, keks);
    }

    final class AesGcmKeyWrapper implements KeyWrapper {
        private static final int IV_LENGTH = 12;
        private static final int GCM_TAG_BITS = 128;
        private static final ThreadLocal<SecureRandom> RNG = ThreadLocal.withInitial(SecureRandom::new);

        private final String activeKekId;
        private final Map<String, byte[]> keks;

        AesGcmKeyWrapper(String activeKekId, Map<String, byte[]> keks) {
            this.activeKekId = Objects.requireNonNull(activeKekId, "activeKekId");
            Objects.requireNonNull(keks, "keks");
            Map<String, byte[]> copy = new LinkedHashMap<>(keks.size());
            for (Map.Entry<String, byte[]> e : keks.entrySet()) {
                byte[] key = Objects.requireNonNull(e.getValue(), "KEK bytes for " + e.getKey());
                if (key.length != 32) {
                    throw new IllegalArgumentException("KEK '" + e.getKey() + "' must be exactly 32 bytes (AES-256)");
                }
                copy.put(Objects.requireNonNull(e.getKey()), key.clone());
            }
            if (!copy.containsKey(activeKekId)) {
                throw new IllegalArgumentException("activeKekId '" + activeKekId + "' is not present in keks map");
            }
            this.keks = copy;
        }

        @Override
        public String activeKekId() {
            return activeKekId;
        }

        @Override
        public byte[] wrap(String kekId, String subjectHash, int keyVersion, byte[] plainDek) {
            byte[] kek = requireKek(kekId);
            byte[] iv = new byte[IV_LENGTH];
            RNG.get().nextBytes(iv);
            byte[] aad = wrapAad(kekId, subjectHash, keyVersion);
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(kek, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
                cipher.updateAAD(aad);
                byte[] ct = cipher.doFinal(plainDek);
                ByteBuffer out = ByteBuffer.allocate(IV_LENGTH + ct.length);
                out.put(iv).put(ct);
                return out.array();
            } catch (GeneralSecurityException e) {
                throw new VardeException("Failed to wrap subject DEK", e);
            }
        }

        @Override
        public byte[] unwrap(String kekId, String subjectHash, int keyVersion, byte[] wrappedDek) {
            if (wrappedDek.length <= IV_LENGTH) {
                throw new VardeException("Truncated wrapped DEK");
            }
            byte[] kek = requireKek(kekId);
            byte[] iv = new byte[IV_LENGTH];
            System.arraycopy(wrappedDek, 0, iv, 0, IV_LENGTH);
            byte[] ct = new byte[wrappedDek.length - IV_LENGTH];
            System.arraycopy(wrappedDek, IV_LENGTH, ct, 0, ct.length);
            byte[] aad = wrapAad(kekId, subjectHash, keyVersion);
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(kek, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
                cipher.updateAAD(aad);
                return cipher.doFinal(ct);
            } catch (GeneralSecurityException e) {
                throw new VardeException("Failed to unwrap subject DEK", e);
            }
        }

        private byte[] requireKek(String kekId) {
            byte[] kek = keks.get(kekId);
            if (kek == null) {
                throw new VardeException("Unknown KEK id: " + kekId);
            }
            return kek;
        }

        private static byte[] wrapAad(String kekId, String subjectHash, int keyVersion) {
            byte[] k = kekId.getBytes(StandardCharsets.UTF_8);
            byte[] s = subjectHash.getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(4 + k.length + 4 + s.length + 4);
            buf.putInt(k.length).put(k).putInt(s.length).put(s).putInt(keyVersion);
            return buf.array();
        }
    }
}
