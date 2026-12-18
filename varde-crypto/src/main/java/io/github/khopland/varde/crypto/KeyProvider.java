package io.github.khopland.varde.crypto;

import java.util.Objects;

/**
 * Supplies KEK-wrapped per-subject 256-bit AES keys, key rotation, shreddable per-subject
 * tokenization subkeys, and GDPR crypto-shredding.
 */
public interface KeyProvider {

    /**
     * Returns the active AES-256 key and metadata for {@code subjectId}, creating version 1 if absent.
     *
     * @throws SubjectShreddedException if the subject has been shredded
     */
    SubjectKey activeKeyFor(String subjectId);

    /**
     * Returns the 32-byte AES-256 key for {@code (subjectHash, keyVersion)} during decryption.
     *
     * @throws SubjectShreddedException if the subject has been shredded or does not exist
     */
    byte[] keyForHash(String subjectHash, int keyVersion);

    /**
     * Returns the 32-byte per-subject tokenization key derived from version 1 of the subject's DEK,
     * creating version 1 if absent. Destroying the subject via {@link #shred(String)} irreversibly
     * destroys this tokenization key as well.
     *
     * @throws SubjectShreddedException if the subject has been shredded
     */
    byte[] tokenizationKeyFor(String subjectId);

    /**
     * Same key as {@link #tokenizationKeyFor(String)}, for a caller that already holds {@code active}, the result of
     * {@link #activeKeyFor(String)} for the same subject. Override it to derive the key without fetching
     * {@code active} again; the default ignores it.
     *
     * @throws SubjectShreddedException if the subject has been shredded
     */
    default byte[] tokenizationKeyFor(String subjectId, SubjectKey active) {
        return tokenizationKeyFor(subjectId);
    }

    /** Rotates a subject's active encryption key to a new version (existing versions stay readable until shredded). */
    SubjectKey rotate(String subjectId);

    /** Irreversibly destroys all key versions for {@code subjectId} (GDPR crypto-shredding). */
    void shred(String subjectId);

    /** Active or rotated subject encryption key identified by pseudonymous {@code subjectHash} + {@code keyVersion}. */
    @SuppressWarnings("ArrayRecordComponent")
    record SubjectKey(String subjectHash, int keyVersion, byte[] aesKey) {
        public SubjectKey {
            Objects.requireNonNull(subjectHash, "subjectHash");
            Objects.requireNonNull(aesKey, "aesKey");
            if (keyVersion < 1) {
                throw new IllegalArgumentException("keyVersion must be >= 1");
            }
            if (aesKey.length != 32) {
                throw new IllegalArgumentException("aesKey must be 32 bytes");
            }
            aesKey = aesKey.clone();
        }

        @Override
        public byte[] aesKey() {
            return aesKey.clone();
        }
    }
}
