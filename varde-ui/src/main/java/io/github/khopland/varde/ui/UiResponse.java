package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A transport-agnostic HTTP response from {@link VardeUi}.
 *
 * <p>Adapters should write {@link VardeUi#SECURITY_HEADERS} along with {@code Content-Type} and, when non-null,
 * {@code Cache-Control}.
 */
public final class UiResponse {

    private final int status;
    private final String contentType;
    private final byte[] body;
    private final @Nullable String cacheControl;

    public UiResponse(int status, String contentType, byte[] body, @Nullable String cacheControl) {
        this.status = status;
        this.contentType = Objects.requireNonNull(contentType, "contentType");
        this.body = Objects.requireNonNull(body, "body");
        this.cacheControl = cacheControl;
    }

    public int status() {
        return status;
    }

    public String contentType() {
        return contentType;
    }

    public byte[] body() {
        return body;
    }

    public @Nullable String cacheControl() {
        return cacheControl;
    }

    static UiResponse json(int status, String json) {
        return new UiResponse(status, "application/json; charset=utf-8", json.getBytes(StandardCharsets.UTF_8), "no-store");
    }
}
