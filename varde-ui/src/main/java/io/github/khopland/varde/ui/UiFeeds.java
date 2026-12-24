package io.github.khopland.varde.ui;

import java.time.Duration;
import java.util.Objects;

import javax.sql.DataSource;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.Sql;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Shows, pauses and resumes feeds in the tables of {@code varde-feed}, which need not be on the classpath. */
final class UiFeeds {

    /** Who the pause of a feed is by, next to the reason the operator gave. */
    static final String PAUSED_BY = "dashboard";

    private static final Logger log = LoggerFactory.getLogger(UiFeeds.class);
    private static final TypeRef<String> STRING = TypeRef.of(String.class);
    private static final Sql FEEDS = Sql.load(UiFeeds.class, "feeds");
    private static final Sql FEED = Sql.load(UiFeeds.class, "feed");
    private static final Sql PAUSE = Sql.load(UiFeeds.class, "feed_pause");
    private static final Sql NOTE = Sql.load(UiFeeds.class, "feed_note");
    private static final Sql POLLS = Sql.load(UiFeeds.class, "feed_polls");

    private final Db db = new Db(() -> Duration.ZERO);
    private final DataSource dataSource;
    private final Varde varde;

    UiFeeds(DataSource dataSource, Varde varde) {
        this.dataSource = QueryTimeouts.wrap(dataSource, VardeUiServer.ADMIN_QUERY_TIMEOUT);
        this.varde = varde;
    }

    /** All feeds, as JSON. */
    String list() {
        return Objects.requireNonNull(json("list feeds", db.sql(FEEDS)));
    }

    /** A feed with its partitions, replays and history as JSON, or null if there is none by that name. */
    @Nullable String detail(String feed) {
        return json("load feed " + feed, db.sql(FEED).set("feed", feed));
    }

    private @Nullable String json(String failure, Db.Call call) {
        return ExtensionJdbc.<@Nullable String>inAutoCommit(dataSource, "Failed to " + failure, conn -> call.one(conn, rs -> rs.getString(1)));
    }

    /**
     * Pauses or resumes a feed, or one partition of it, as {@code VardeFeeds} does: the flags, the history and the polls
     * of what may run again are one transaction. Returns false if there is no such feed or partition.
     */
    boolean pause(FeedPath path, boolean paused, @Nullable String reason) {
        String partition = Objects.requireNonNullElse(path.partition(), "");
        String topic = "feed." + path.feed();
        Db.Call pause = db.sql(PAUSE).set("feed", path.feed()).set("partition", partition).set("paused", paused)
            .set("reason", paused ? reason : null).set("by", paused ? PAUSED_BY : null);
        Db.Call note = db.sql(NOTE).set("feed", path.feed()).set("partition", path.partition())
            .set("action", paused ? "PAUSE" : "RESUME").set("detail", reason == null ? PAUSED_BY : PAUSED_BY + ": " + reason);
        Db.Call polls = db.sql(POLLS).set("feed", path.feed()).set("partition", partition).set("topic", topic);
        Varde.@Nullable Pusher pushed = ExtensionJdbc.<Varde.@Nullable Pusher>inTransaction(dataSource,
            "Failed to " + (paused ? "pause" : "resume") + " feed " + path.feed(), conn -> {
                if (pause.update(conn) == 0) {
                    return null;
                }
                note.update(conn);
                Varde.Pusher pusher = varde.on(conn);
                // A partition that has a poll waiting keeps just that
                pusher.pushAll(polls.list(conn, rs -> TaskDraft.builderInternal(topic, STRING, rs.getString(1)).coalesce().build()));
                return pusher;
            });
        if (pushed != null && !paused) {
            pushed.afterCommit();
            runPollsNow(topic, path.partition());
        }
        return pushed != null;
    }

    /** Pulls forward polls that were scheduled for later, as a paused partition's is. */
    private void runPollsNow(String topic, @Nullable String partition) {
        try {
            varde.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT)
                .tasks(VardeAdmin.Selector.builder(topic).identifier(partition).limit(10_000).build()).runNow();
        } catch (RuntimeException e) {
            // The feed is resumed all the same, and is polled when its polls are due
            log.warn("Resumed '{}', but could not run its polls at once", topic, e);
        }
    }
}
