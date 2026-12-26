package io.github.khopland.varde.quarkus.runtime;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.security.Principal;
import java.util.Map;
import java.util.Objects;

import jakarta.annotation.Priority;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.Interceptor;
import jakarta.interceptor.InterceptorBinding;
import jakarta.interceptor.InvocationContext;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.jspecify.annotations.Nullable;

/** What the admin API's resources have in common. */
public final class AdminErrors {
    private AdminErrors() {}

    /** Answers with {@link Refusing#status}. An exception mapper would do so for the application's own resources too. */
    @InterceptorBinding
    @Retention(RetentionPolicy.RUNTIME)
    @Target(ElementType.TYPE)
    public @interface Answered {}

    /** Knows which exceptions are the caller's fault. */
    public interface Refusing {
        /** The HTTP status for {@code e}, or 0 if it is a bug. */
        int status(RuntimeException e);
    }

    /** Turns what the caller did wrong into an answer that says what. */
    @Answered
    @Interceptor
    @Priority(Interceptor.Priority.LIBRARY_BEFORE)
    public static class Answering {
        @AroundInvoke
        @Nullable Object answer(InvocationContext call) throws Exception {
            try {
                return call.proceed();
            } catch (WebApplicationException e) {
                throw e;
            } catch (RuntimeException e) {
                int status = call.getTarget() instanceof Refusing resource ? resource.status(e) : 0;
                throw status == 0 ? e : new WebApplicationException(e, response(status, e));
            }
        }
    }

    static Response response(int status, RuntimeException e) {
        return Response.status(status).type(MediaType.APPLICATION_JSON_TYPE)
            .entity(Map.of("error", Objects.requireNonNullElse(e.getMessage(), "Invalid request"))).build();
    }

    /** The name of whoever sent the request, or null if they are not signed in. */
    static @Nullable String caller(@Nullable SecurityContext security) {
        Principal user = security == null ? null : security.getUserPrincipal();
        return user == null || user.getName() == null || user.getName().isBlank() ? null : user.getName();
    }
}
