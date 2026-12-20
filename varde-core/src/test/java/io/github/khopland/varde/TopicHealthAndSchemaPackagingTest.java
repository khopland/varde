package io.github.khopland.varde;

import java.io.InputStream;
import javax.xml.parsers.DocumentBuilderFactory;

import io.github.khopland.varde.engine.SchemaMigrator;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import static org.assertj.core.api.Assertions.assertThat;

class TopicHealthAndSchemaPackagingTest {

    @Test
    void liquibaseChangelogIncludesTheModuleChangelogs() throws Exception {
        String master = "/" + SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length());
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(master)) {
            assertThat(in).as("Liquibase changelog at %s", master).isNotNull();
            Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(in);
            Element includeAll = (Element) doc.getElementsByTagName("includeAll").item(0);
            assertThat(includeAll.getAttribute("path")).isEqualTo("changes/");
            assertThat(includeAll.getAttribute("relativeToChangelogFile")).isEqualTo("true");
        }
        // Only the core is on this module's class path; the starter's VardeSchemaMigrationTest covers every module
        assertThat(SchemaMigrator.scriptNames()).containsExactly(
            "V001__varde_schema.sql", "V005__varde_dedup_window.sql", "V006__varde_task_batch.sql",
            "V007__varde_fair_ordering.sql", "V008__varde_core_consolidation.sql", "V012__varde_index_tuning.sql");
    }
}
