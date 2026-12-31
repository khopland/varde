package io.github.khopland.varde;

import java.io.InputStream;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaPackagingTest {

    @Test
    void liquibaseChangelogIncludesTheModuleChangelogs() throws Exception {
        String master = "/" + SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length());
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(master)) {
            assertThat(in).as("Liquibase changelog at %s", master).isNotNull();
            Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(in);
            Element property = (Element) doc.getElementsByTagName("property").item(0);
            assertThat(property.getAttribute("name")).isEqualTo("varde.schema");
            assertThat(property.getAttribute("value")).isEqualTo("varde");
            Element includeAll = (Element) doc.getElementsByTagName("includeAll").item(0);
            assertThat(includeAll.getAttribute("path")).isEqualTo("changes/");
            assertThat(includeAll.getAttribute("relativeToChangelogFile")).isEqualTo("true");
        }
        // Only the core is on this module's class path; the starter's VardeSchemaMigrationTest covers every module
        assertThat(SchemaMigrator.scriptNames()).containsExactly(
            "V001__varde_schema.sql",
            "V006__varde_batch_cancelled_idx.sql");
    }

    @Test
    void scriptsReturnsVersionedMetadataRenderedForCustomSchema() {
        List<SchemaMigrator.SchemaScript> scripts = SchemaMigrator.scripts("orders_q");
        assertThat(scripts).hasSize(2);
        SchemaMigrator.SchemaScript core = scripts.getFirst();
        assertThat(core.version()).isEqualTo(1);
        assertThat(core.module()).isEqualTo("varde-core");
        assertThat(core.description()).isEqualTo("varde schema");
        assertThat(core.sql())
            .contains("CREATE SCHEMA orders_q", "nspname = 'orders_q'", "orders_q.run_queue", "orders_q.task_view",
                "batch_key", "task_batch_active_key_uq", "ON orders_q.task_batch (batch_key)")
            .doesNotContain("varde.");
    }
}
