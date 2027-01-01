package io.github.khopland.varde;

import org.jspecify.annotations.Nullable;

/**
 * Whether a task's payload decodes ({@link VardeAdmin#checkDecode(SelectorScope, TaskSelector)}).
 *
 * @param error why it does not, or null if it does
 */
public record DecodeCheck(long taskId, String contentType, @Nullable String error) {

    public boolean decodes() {
        return error == null;
    }
}
