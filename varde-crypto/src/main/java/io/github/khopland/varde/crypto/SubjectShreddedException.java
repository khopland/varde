package io.github.khopland.varde.crypto;

import io.github.khopland.varde.VardeException;

/**
 * Thrown when encrypting or decrypting a task whose subject key has been crypto-shredded.
 * Carries only the pseudonymous {@code subjectHash}, never the raw subject identifier.
 */
public final class SubjectShreddedException extends VardeException {

    private final String subjectHash;

    public SubjectShreddedException(String subjectHash) {
        super("Encryption key for subject has been shredded");
        this.subjectHash = subjectHash;
    }

    public String subjectHash() {
        return subjectHash;
    }
}
