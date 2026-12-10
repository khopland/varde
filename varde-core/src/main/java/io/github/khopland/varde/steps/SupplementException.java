package io.github.khopland.varde.steps;

import io.github.khopland.varde.VardeException;

/**
 * Thrown on a runtime supplement contract violation: accessing an undeclared key, reading a missing
 * required value, writing a key twice, or returning {@code null} from a value factory.
 *
 * <p>Because these indicate a programming or wiring defect rather than a transient failure,
 * {@link Pipeline#run} lets them propagate directly and {@link Pipeline#handle} dead-letters the
 * batch instead of retrying.
 */
public final class SupplementException extends VardeException {

    public SupplementException(String message) {
        super(message);
    }

    public SupplementException(String message, Throwable cause) {
        super(message, cause);
    }
}
