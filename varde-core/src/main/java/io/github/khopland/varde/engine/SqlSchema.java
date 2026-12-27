package io.github.khopland.varde.engine;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The Postgres schema one Varde instance lives in, and the renderer that points Varde's SQL at it.
 *
 * <p>Every SQL text in Varde is written against the {@code varde} schema. {@link #render} rewrites
 * it for this schema:
 * <ul>
 *   <li>{@code varde.<name>} becomes {@code <schema>.<name>}, including inside string literals such
 *       as {@code nextval('varde.task_id_seq')};</li>
 *   <li>{@code CREATE SCHEMA ... varde} and the literal {@code 'varde'} (catalog lookups) name the schema;</li>
 *   <li>the classid of every advisory lock (Varde uses 1001 for claims of a key and 1003 for
 *       migrations) is mixed with a hash of the schema name. Two instances in one database then never
 *       take each other's locks.</li>
 * </ul>
 * The default schema renders every text unchanged, so the default costs nothing. Other schemas cache
 * each rendered constant, so the hot path does one map lookup and no string building.
 */
public final class SqlSchema {

    /** The schema Varde uses unless configured otherwise. */
    public static final String DEFAULT_NAME = "varde";

    public static final SqlSchema DEFAULT = new SqlSchema(DEFAULT_NAME);

    private static final Pattern NAME = Pattern.compile("[a-z_][a-z0-9_]{0,50}");
    /** Postgres reserved keywords that cannot be used unquoted as a schema name. */
    private static final Set<String> RESERVED_KEYWORDS = Set.of(
        "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
        "both", "case", "cast", "check", "collate", "column", "constraint", "create",
        "current_catalog", "current_date", "current_role", "current_time", "current_timestamp", "current_user",
        "default", "deferrable", "desc", "distinct", "do", "else", "end", "except",
        "false", "fetch", "for", "foreign", "from", "grant", "group", "having",
        "in", "initially", "intersect", "into", "lateral", "leading", "limit", "localtime", "localtimestamp",
        "not", "null", "offset", "on", "only", "or", "order", "placing", "primary",
        "references", "returning", "select", "session_user", "some", "symmetric", "system_user",
        "table", "then", "to", "trailing", "true", "union", "unique", "user", "using",
        "variadic", "when", "where", "window", "with"
    );
    private static final Pattern QUALIFIED = Pattern.compile("(?<![A-Za-z0-9_$.])varde\\.(?=[a-z_%\"])");
    private static final Pattern SCHEMA_LITERAL = Pattern.compile("'varde'");
    private static final Pattern CREATE_SCHEMA = Pattern.compile("(?i)(CREATE\\s+SCHEMA\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?)varde\\b");
    private static final Pattern ADVISORY = Pattern.compile("(pg_(?:try_)?advisory_(?:xact_)?lock(?:_shared)?\\(\\s*)(1001|1003)(\\s*,)");
    private static final int CACHE_LIMIT = 1024;

    private final String name;
    private final int lockSalt;
    private final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    private SqlSchema(String name) {
        this.name = name;
        this.lockSalt = DEFAULT_NAME.equals(name) ? 0 : salt(name);
    }

    /**
     * The schema called {@code name}: lower case letters, digits and underscores, starting with a
     * letter or underscore, at most 51 characters (so derived names such as the NOTIFY channel fit
     * Postgres's 63-byte identifier limit).
     */
    public static SqlSchema of(String name) {
        Objects.requireNonNull(name, "schema");
        if (DEFAULT_NAME.equals(name)) {
            return DEFAULT;
        }
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Schema name must match [a-z_][a-z0-9_]{0,50} (unquoted lower-case identifier): " + name);
        }
        if (name.startsWith("pg_")) {
            throw new IllegalArgumentException(
                "Schema name must not start with reserved Postgres prefix 'pg_': " + name);
        }
        if (RESERVED_KEYWORDS.contains(name)) {
            throw new IllegalArgumentException(
                "Schema name must not be a reserved Postgres keyword: " + name);
        }
        return new SqlSchema(name);
    }

    public String name() {
        return name;
    }

    public boolean isDefault() {
        return lockSalt == 0;
    }

    /** {@code LISTEN}/{@code NOTIFY} channel for ready-work wake-ups. */
    public String notifyChannel() {
        return name + "_ready";
    }

    /** {@code classid} of an advisory lock in Varde's namespace {@code base} (1001 or 1003) for this schema. */
    public int lockClass(int base) {
        return base ^ lockSalt;
    }

    /**
     * {@code dataSource} with every SQL string rendered for this schema (unchanged for the default
     * schema). For modules and extensions that run their own SQL against Varde's tables.
     */
    public javax.sql.DataSource wrap(javax.sql.DataSource dataSource) {
        return SchemaJdbc.wrap(dataSource, this);
    }

    /** {@code connection} with every SQL string rendered for this schema (unchanged for the default schema). */
    public Connection wrap(Connection connection) {
        return SchemaJdbc.wrap(connection, this);
    }

    /** {@code template} (written against {@code varde}) rewritten for this schema. */
    public String render(String template) {
        if (lockSalt == 0) {
            return template;
        }
        String cached = cache.get(template);
        if (cached != null) {
            return cached;
        }
        String rendered = rewrite(template);
        if (cache.size() < CACHE_LIMIT) {
            cache.putIfAbsent(template, rendered);
        }
        return rendered;
    }

    private String rewrite(String sql) {
        String out = QUALIFIED.matcher(sql).replaceAll(Matcher.quoteReplacement(name + "."));
        out = CREATE_SCHEMA.matcher(out).replaceAll("$1" + name);
        out = SCHEMA_LITERAL.matcher(out).replaceAll(Matcher.quoteReplacement("'" + name + "'"));
        Matcher m = ADVISORY.matcher(out);
        StringBuilder sb = new StringBuilder(out.length());
        while (m.find()) {
            int base = Integer.parseInt(m.group(2));
            m.appendReplacement(sb, Matcher.quoteReplacement(m.group(1) + lockClass(base) + m.group(3)));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /**
     * A non-zero salt in bits 16..30 (keeps the classid positive and away from the low base values),
     * from the FNV-1a hash of the name.
     */
    private static int salt(String name) {
        int h = 0x811c9dc5;
        for (byte b : name.getBytes(StandardCharsets.UTF_8)) {
            h ^= b & 0xff;
            h *= 0x01000193;
        }
        int salt = (h & 0x7fff) << 16;
        return salt == 0 ? 1 << 16 : salt;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SqlSchema other && other.name.equals(name);
    }

    @Override
    public int hashCode() {
        return name.hashCode();
    }

    @Override
    public String toString() {
        return name;
    }
}
