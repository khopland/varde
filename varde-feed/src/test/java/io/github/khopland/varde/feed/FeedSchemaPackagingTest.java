package io.github.khopland.varde.feed;

import java.io.InputStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;

import io.github.khopland.varde.engine.SchemaMigrator;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.assertj.core.api.Assertions.assertThat;

/** The feed module ships Flyway and Liquibase packaging like the core's {@link SchemaMigrator}. */
class FeedSchemaPackagingTest {

    private static final String DB_DIR = "/io/github/khopland/varde/feed/db/";

    @Test
    void liquibaseChangelogReferencesTheScriptsInOrder() throws Exception {
        assertThat(VardeFeeds.LIQUIBASE_CHANGELOG).startsWith("classpath:");
        String resource = "/" + VardeFeeds.LIQUIBASE_CHANGELOG.substring("classpath:".length());
        try (InputStream in = VardeFeeds.class.getResourceAsStream(resource)) {
            assertThat(in).as("Liquibase changelog at %s", resource).isNotNull();
            Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(in);
            NodeList sqlFiles = doc.getElementsByTagName("sqlFile");
            List<String> referenced = new ArrayList<>();
            for (int i = 0; i < sqlFiles.getLength(); i++) {
                Element el = (Element) sqlFiles.item(i);
                assertThat(el.getAttribute("relativeToChangelogFile")).isEqualTo("true");
                assertThat(el.getAttribute("splitStatements")).isEqualTo("false");
                String path = el.getAttribute("path");
                assertThat(path).startsWith("../");
                referenced.add(path.substring("../".length()));
            }
            NodeList changeSets = doc.getElementsByTagName("changeSet");
            for (int i = 0; i < changeSets.getLength(); i++) {
                assertThat(((Element) changeSets.item(i)).getAttribute("id")).startsWith("varde-feed-");
            }
            assertThat(referenced).containsExactlyElementsOf(VardeFeeds.scriptNames());
        }
    }

    @Test
    void flywayLocationHoldsTheScripts() {
        assertThat(VardeFeeds.FLYWAY_LOCATION).isEqualTo("classpath:" + DB_DIR.substring(1, DB_DIR.length() - 1));
        assertThat(VardeFeeds.scriptNames()).isNotEmpty().allSatisfy(name -> {
            assertThat(name).matches("V\\d+__.+\\.sql");
            assertThat(VardeFeeds.class.getResource(DB_DIR + name)).as("script %s", name).isNotNull();
        });
    }

    @Test
    void flywayAppliesTheScriptsWithAHistoryTableOfTheirOwn() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            var result = Flyway.configure()
                .dataSource(db.dataSource())
                .locations(VardeFeeds.FLYWAY_LOCATION)
                .table("varde_feed_schema_history")
                .load()
                .migrate();
            assertThat(result.migrationsExecuted).isEqualTo(VardeFeeds.scriptNames().size());
            assertThat(tableExists(db, "varde", "feed_partition")).isTrue();
        }
    }

    @Test
    void migratesIntoAnotherSchema() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            SchemaMigrator.migrate(db.dataSource(), SqlSchema.of("feed_alt"));
            VardeFeeds.migrate(db.dataSource(), "feed_alt");
            VardeFeeds.migrate(db.dataSource(), SqlSchema.of("feed_alt")); // idempotent
            assertThat(tableExists(db, "feed_alt", "feed_partition")).isTrue();
            assertThat(tableExists(db, "varde", "feed_partition")).isFalse();
        }
    }

    @Test
    void scriptRendersForTheSchema() {
        List<String> rendered = VardeFeeds.script(SqlSchema.of("feed_alt"));
        assertThat(rendered).hasSameSizeAs(VardeFeeds.scriptNames());
        assertThat(String.join("\n", rendered)).contains("feed_alt.feed_partition").doesNotContain("varde.");
        assertThat(VardeFeeds.script(SqlSchema.DEFAULT).getFirst()).contains("varde.feed_partition");
    }

    private static boolean tableExists(EmbeddedVardePostgres.TestDatabase db, String schema, String table)
        throws Exception {
        try (Connection conn = db.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT to_regclass('" + schema + "." + table + "') IS NOT NULL")) {
            rs.next();
            return rs.getBoolean(1);
        }
    }
}
