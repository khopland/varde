package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PGobject;

/**
 * Runs {@link Sql} statements, one at a time or several in one round trip. Several statements in auto-commit mode are
 * one transaction, and each sees what committed before it started. For Varde's own modules, not part of the public API.
 */
public final class Db {

    private record Type(String name, IntFunction<Object[]> array) {}

    private static final Map<String, Type> TYPES = Map.of(
        "bigint", new Type("int8", Long[]::new), "int", new Type("int4", Integer[]::new),
        "smallint", new Type("int2", Short[]::new), "boolean", new Type("bool", Boolean[]::new),
        "text", new Type("text", String[]::new), "jsonb", new Type("jsonb", String[]::new),
        "bytea", new Type("bytea", byte[][]::new), "timestamptz", new Type("timestamptz", String[]::new),
        "uuid", new Type("uuid", UUID[]::new));

    /**
     * Plan settings for claims: a generic plan on every run, and never a plan that reads the whole queue because its
     * statistics are old.
     */
    private static final Sql PLAN = Sql.load("claim/plan_settings");
    private static final Sql ASYNC = Sql.load("claim/async_commit");

    private final Supplier<Duration> clockOffset;

    public Db(Supplier<Duration> clockOffset) {
        this.clockOffset = clockOffset;
    }

    @FunctionalInterface
    public interface Row<T> {
        T map(ResultSet rs) throws SQLException;
    }

    public Call sql(Sql sql) {
        return new Call(sql);
    }

    Call planSettings() {
        return sql(PLAN);
    }

    /** The transaction may be lost in a crash of the database, but not without those after it. */
    public Call asyncCommit() {
        return sql(ASYNC);
    }

    /** The database clock, moved by the test clock's offset. */
    public Instant now(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT now()"); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getTimestamp(1).toInstant().plusNanos(offsetMicros() * 1_000L);
        }
    }

    long offsetMicros() {
        Duration offset = clockOffset.get();
        return offset == null || offset.isZero() ? 0L : offset.toNanos() / 1_000L;
    }

    /** One statement with its parameters. */
    public final class Call {
        private final Sql sql;
        private final Map<String, @Nullable Object> args = new HashMap<>();

        private Call(Sql sql) {
            this.sql = sql;
        }

        public Call set(String name, @Nullable Object value) {
            args.put(name, value);
            return this;
        }

        /** Sets an array parameter to one value per item, or to NULL when every value is null. */
        public <T extends @Nullable Object> Call column(
            String name, List<T> items, Function<? super T, ? extends @Nullable Object> value
        ) {
            List<@Nullable Object> column = new ArrayList<>(items.size());
            boolean any = false;
            for (T item : items) {
                Object v = value.apply(item);
                any |= v != null;
                column.add(v);
            }
            return set(name, any ? column : null);
        }

        public <T> List<T> list(Connection conn, Row<T> row) throws SQLException {
            try (Results results = run(conn, List.of(this))) {
                return results.list(row);
            }
        }

        public <T> @Nullable T one(Connection conn, Row<T> row) throws SQLException {
            List<T> rows = list(conn, row);
            return rows.isEmpty() ? null : rows.getFirst();
        }

        public int update(Connection conn) throws SQLException {
            try (Results results = run(conn, List.of(this))) {
                return results.count();
            }
        }

        public boolean exists(Connection conn) throws SQLException {
            return Boolean.TRUE.equals(one(conn, rs -> rs.getBoolean(1)));
        }
    }

    /** Sends the statements in one round trip. Read the results in the same order. */
    public Results run(Connection conn, List<Call> calls) throws SQLException {
        long offset = offsetMicros();
        String sqlText;
        if (calls.size() == 1) {
            sqlText = calls.getFirst().sql.text(offset);
        } else {
            StringBuilder text = new StringBuilder();
            for (Call call : calls) {
                text.append(text.isEmpty() ? "" : ";\n").append(call.sql.text(offset));
            }
            sqlText = text.toString();
        }
        PreparedStatement ps = conn.prepareStatement(sqlText);
        try {
            int i = 1;
            for (Call call : calls) {
                for (Sql.Param param : call.sql.params) {
                    if (!call.args.containsKey(param.name())) {
                        throw new IllegalStateException("No value for SQL parameter :" + param.name());
                    }
                    bind(conn, ps, i++, param.type(), call.args.get(param.name()));
                }
            }
            ps.execute();
            return new Results(ps);
        } catch (Throwable t) {
            ps.close();
            throw t;
        }
    }

    public static final class Results implements AutoCloseable {
        private final PreparedStatement ps;
        private boolean first = true;

        private Results(PreparedStatement ps) {
            this.ps = ps;
        }

        public <T> List<T> list(Row<T> row) throws SQLException {
            next();
            List<T> out = new ArrayList<>();
            try (ResultSet rs = Objects.requireNonNull(ps.getResultSet(), "statement returned no rows")) {
                while (rs.next()) {
                    out.add(row.map(rs));
                }
            }
            return out;
        }

        public int count() throws SQLException {
            next();
            return ps.getUpdateCount();
        }

        public void skip() throws SQLException {
            next();
        }

        private void next() throws SQLException {
            if (!first) {
                ps.getMoreResults();
            }
            first = false;
        }

        @Override
        public void close() throws SQLException {
            ps.close();
        }
    }

    /**
     * Binds with an exact type, NULL too. With one parameter of unknown type, the driver splits statements that were
     * sent together into round trips and transactions of their own.
     */
    private static void bind(Connection conn, PreparedStatement ps, int i, String type, @Nullable Object value)
            throws SQLException {
        boolean isArray = type.endsWith("[]");
        Type t = Objects.requireNonNull(TYPES.get(isArray ? type.substring(0, type.length() - 2) : type), type);
        switch (value) {
            case null -> ps.setNull(i, Types.OTHER, isArray ? "_" + t.name : t.name);
            case Collection<?> items when isArray -> ps.setArray(i, conn.createArrayOf(t.name, t.name.equals("timestamptz")
                ? items.stream().map(v -> v != null ? v.toString() : null).toArray(String[]::new) : items.toArray(t.array)));
            case Instant instant -> ps.setObject(i, instant.atOffset(ZoneOffset.UTC));
            case byte[] bytes -> ps.setBytes(i, bytes);
            case String text -> {
                PGobject typed = new PGobject(); // setString has no type when the URL says stringtype=unspecified
                typed.setType(t.name);
                typed.setValue(text);
                ps.setObject(i, typed);
            }
            default -> ps.setObject(i, value);
        }
    }

    public static @Nullable Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value != null ? value.toInstant() : null;
    }

    /** A column that is never NULL. */
    public static Instant time(ResultSet rs, String column) throws SQLException {
        return rs.getTimestamp(column).toInstant();
    }

    static @Nullable Long id(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, Long.class);
    }

    static List<Long> ids(ResultSet rs, String column) throws SQLException {
        Array array = rs.getArray(column);
        return array != null ? List.of((Long[]) array.getArray()) : List.of();
    }
}
