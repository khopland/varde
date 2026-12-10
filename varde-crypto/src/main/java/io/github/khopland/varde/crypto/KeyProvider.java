package io.github.khopland.varde.crypto;

/**
 * Supplies per-subject 256-bit AES keys and the HMAC key used for deterministic identifier tokenization.
 */
public interface KeyProvider {

    /**
     * Returns the 32-byte AES-256 key for {@code subjectId}, creating one if absent.
     *
     * @throws SubjectShreddedException if the subject's key was shredded
     */
    byte[] keyFor(String subjectId);

    /**
     * Returns the 32-byte AES-256 key for {@code subjectId} during decryption.
     *
     * @throws SubjectShreddedException if the subject's key was shredded or does not exist
     */
    byte[] existingKeyFor(String subjectId);

    /** Secret key (at least 32 bytes) used for HMAC-SHA256 tokenization of PII identifiers. */
    byte[] hmacKey();

    /** Irreversibly destroys the subject's key material (GDPR crypto-shredding). */
    void shred(String subjectId);
}
