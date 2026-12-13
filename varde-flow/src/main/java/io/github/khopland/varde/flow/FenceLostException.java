package io.github.khopland.varde.flow;

import io.github.khopland.varde.VardeException;

/**
 * An activation tried to record progress after a newer activation of the same run took over (for example after
 * this node lost its lease during a long pause). The stale activation stops without writing anything; the newer one
 * carries on.
 */
public class FenceLostException extends VardeException {

    public FenceLostException(String message) {
        super(message);
    }
}
