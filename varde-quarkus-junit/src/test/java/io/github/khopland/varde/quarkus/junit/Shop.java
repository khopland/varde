package io.github.khopland.varde.quarkus.junit;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.quarkus.VardeScheduled;
import io.github.khopland.varde.quarkus.VardeTask;
import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.workflow.Flow;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import io.quarkus.runtime.StartupEvent;
import javax.sql.DataSource;

/** The application under test. */
@ApplicationScoped
class Shop {
    @VardeName("receipt")
    interface Receipts extends TopicSpec<String> {}

    @VardeName("number")
    interface Numbers extends TopicSpec<String> {}

    private final List<String> seen = new CopyOnWriteArrayList<>();

    @Inject
    Varde varde;
    @Inject
    DataSource database;

    List<String> seen() {
        return seen;
    }

    void start(@Observes StartupEvent event) throws SQLException {
        update("create table if not exists receipt (id text primary key)");
        update("truncate receipt");
    }

    @Transactional
    void order(String id) {
        varde.push(Receipts.class, id, id);
    }

    @VardeTask(Receipts.class)
    @Transactional
    void receipt(Task<String> task) throws SQLException {
        update("insert into receipt values ('" + task.payload() + "') on conflict do nothing");
    }

    @VardeTask(Numbers.class)
    void number(String number) {
        seen.add("number " + number);
    }

    @VardeScheduled(name = "nightly", cron = "0 3 * * *")
    void nightly() {
        seen.add("nightly");
    }

    @VardeWorkflow("reminder")
    void remind(Flow flow) {
        flow.sleep(Duration.ofDays(3));
        flow.step("remind", () -> {
            seen.add("reminded");
        });
    }

    long receipts(String id) {
        try (Connection connection = database.getConnection(); var statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("select count(*) from receipt where id like '" + id + "%'")) {
            rows.next();
            return rows.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private void update(String sql) throws SQLException {
        try (Connection connection = database.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate(sql);
        }
    }

    @Singleton
    static class NumbersFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<String, Long> read(String partition, Long cursor, int max) {
                    return cursor == 0L ? Page.last(List.of("one"), 1L) : Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext context) {
            context.push(Numbers.class, entry, entry);
        }
    }
}
