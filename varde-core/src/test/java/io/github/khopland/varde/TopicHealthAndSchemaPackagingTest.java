package io.github.khopland.varde;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;

import io.github.khopland.varde.engine.SchemaMigrator;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.assertj.core.api.Assertions.assertThat;

class TopicHealthAndSchemaPackagingTest {

    @Test
    void liquibaseChangelogMatchesSchemaMigratorScriptsInOrder() throws Exception {
        String resource = "/" + SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length());
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(resource)) {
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
                String scriptName = path.substring("../".length());
                referenced.add(scriptName);
                assertThat(SchemaMigrator.class.getResource("/io/github/khopland/varde/db/" + scriptName))
                    .as("SQL script %s", scriptName)
                    .isNotNull();
            }
            assertThat(referenced).containsExactlyElementsOf(SchemaMigrator.scriptNames());
        }
    }
}
