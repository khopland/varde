package io.github.khopland.varde.tidemark;

import java.util.Objects;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.varde.Varde;

/**
 * Tidemark {@link FeedExtension} that wires Varde into every {@link FeedContext}:
 *
 * <ul>
 *   <li>{@code ctx.get(VardeFeedTasks.class)} — stages pushes, cancellations, and signals onto
 *       {@link FeedContext#beforeCommit}, batching pushes per topic without holding a DB connection
 *       while the handler runs, and wakes Varde workers after commit.</li>
 *   <li>{@code ctx.get(Varde.Pusher.class)} — immediate {@link Varde.Pusher} bound to
 *       {@link FeedContext#connection()} with {@link FeedContext#afterCommit} wired once per page,
 *       for handlers that need immediate {@link io.github.khopland.varde.PushResult}s, counts, or
 *       {@link io.github.khopland.varde.Batches}.</li>
 * </ul>
 *
 * <p>Register via {@link Feeds.Builder#extension(FeedExtension)}, or automatically via Spring Boot
 * when {@code varde-tidemark} is on the classpath.
 */
public final class VardeFeedExtension implements FeedExtension {

    private final Varde varde;

    private VardeFeedExtension(Varde varde) {
        this.varde = Objects.requireNonNull(varde, "varde");
    }

    /** Creates an extension bound to {@code varde}. */
    public static VardeFeedExtension of(Varde varde) {
        return new VardeFeedExtension(varde);
    }

    /** The {@link Varde} instance exposed on {@link FeedContext}. */
    public Varde varde() {
        return varde;
    }

    @Override
    public void onBuild(Host host) {
        host.context(Varde.Pusher.class, ctx -> VardeTidemark.pusher(varde, ctx));
        host.context(VardeFeedTasks.class, ctx -> VardeFeedTasks.on(varde, ctx));
    }
}
