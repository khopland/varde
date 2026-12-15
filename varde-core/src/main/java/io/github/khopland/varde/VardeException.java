package io.github.khopland.varde;

import org.jspecify.annotations.Nullable;

/**
 * Unchecked exception thrown by Varde on database, serialization, or lifecycle errors.
 */
public class VardeException extends RuntimeException {

    public VardeException(String message) {
        super(message);
    }

    public VardeException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
