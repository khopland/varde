package io.github.khopland.varde.crypto;

import io.github.khopland.varde.VardeException;

/**
 * Thrown when decrypting or encrypting a task whose subject key has been crypto-shredded.
 */
public final class SubjectShreddedException extends VardeException {

    private final String subjectId;

    public SubjectShreddedException(String subjectId) {
        super("Encryption key for subject has been shredded");
        this.subjectId = subjectId;
    }

    public String subjectId() {
        return subjectId;
    }
}
