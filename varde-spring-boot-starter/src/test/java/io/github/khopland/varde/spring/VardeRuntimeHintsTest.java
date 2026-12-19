package io.github.khopland.varde.spring;

import java.io.IOException;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeReference;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import static org.assertj.core.api.Assertions.assertThat;

class VardeRuntimeHintsTest {

    private static final String RESOURCE_ROOT = "io/github/khopland/varde/";

    @Test
    void registersAllClasspathResourcesUnderVardeNamespace() throws IOException {
        RuntimeHints hints = registerHints();
        PathMatchingResourcePatternResolver resolver =
            new PathMatchingResourcePatternResolver(getClass().getClassLoader());

        Resource[] resources = resolver.getResources("classpath*:" + RESOURCE_ROOT + "**");
        List<String> matchedPaths = new ArrayList<>();
        for (Resource resource : resources) {
            if (!resource.isReadable()) {
                continue;
            }
            String url = resource.getURL().toString();
            int jarSep = url.indexOf("!/");
            String searchIn = jarSep >= 0 ? url.substring(jarSep + 2) : url;
            int rootIdx = searchIn.lastIndexOf(RESOURCE_ROOT);
            if (rootIdx < 0) {
                continue;
            }
            String path = searchIn.substring(rootIdx);
            if (path.endsWith(".sql") || path.endsWith(".html") || path.endsWith(".js")) {
                matchedPaths.add(path);
            }
        }

        assertThat(matchedPaths)
            .as("classpath resources under %s", RESOURCE_ROOT)
            .isNotEmpty()
            .contains(
                "io/github/khopland/varde/db/V001__varde_schema.sql",
                "io/github/khopland/varde/engine/sql/push/push_simple_batch.sql");

        for (String path : matchedPaths) {
            assertThat(RuntimeHintsPredicates.resource().forResource(path))
                .as("resource hint should match %s", path)
                .accepts(hints);
        }
    }

    @Test
    void registersRepresentativeResourcesAcrossAllModules() {
        RuntimeHints hints = registerHints();

        List<String> representativePaths = List.of(
            "io/github/khopland/varde/db/V001__varde_schema.sql",
            "io/github/khopland/varde/engine/sql/admin/active_tasks.sql",
            "io/github/khopland/varde/engine/sql/claim/claim_fifo_body.sql",
            "io/github/khopland/varde/engine/sql/push/push_simple_batch.sql",
            "io/github/khopland/varde/resilience/sql/rate_limit_take.sql",
            "io/github/khopland/varde/recurring/db/V001__varde_recurring.sql",
            "io/github/khopland/varde/feed/db/V001__varde_feed.sql",
            "io/github/khopland/varde/feed/sql/advance_partition.sql",
            "io/github/khopland/varde/flow/db/V001__varde_flow.sql",
            "io/github/khopland/varde/ui/static/index.html");

        for (String path : representativePaths) {
            assertThat(RuntimeHintsPredicates.resource().forResource(path))
                .as("resource hint should match %s", path)
                .accepts(hints);
        }
    }

    @Test
    void registersHikariReflectionHint() {
        RuntimeHints hints = registerHints();

        assertThat(RuntimeHintsPredicates.reflection()
            .onType(TypeReference.of("com.zaxxer.hikari.HikariDataSource"))
            .withMemberCategory(MemberCategory.INVOKE_PUBLIC_METHODS))
            .accepts(hints);
    }

    @Test
    void registersSchemaJdbcProxyHints() {
        RuntimeHints hints = registerHints();

        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(DataSource.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(Connection.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(Statement.class)).accepts(hints);
    }

    @Test
    void registersFlowAdminDtoReflectionHintsForClassesThatExist() throws ClassNotFoundException {
        RuntimeHints hints = registerHints();

        for (String name : VardeRuntimeHints.FLOW_DTO_TYPES) {
            // Each name is real: a renamed class would leave a dead hint and a broken native image
            Class.forName(name, false, getClass().getClassLoader());
            assertThat(RuntimeHintsPredicates.reflection()
                .onType(TypeReference.of(name))
                .withMemberCategories(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS, MemberCategory.INVOKE_PUBLIC_METHODS))
                .as("reflection hint for %s", name)
                .accepts(hints);
        }
        assertThat(VardeRuntimeHints.FLOW_DTO_TYPES).contains(
            io.github.khopland.varde.flow.FlowAdmin.RunInfo.class.getName(),
            io.github.khopland.varde.flow.FlowError.class.getName(),
            io.github.khopland.varde.flow.RunStatus.class.getName(),
            VardeFlowAdminController.RunsPage.class.getName(),
            VardeFlowAdminController.ResetRequest.class.getName());
    }

    private RuntimeHints registerHints() {
        RuntimeHints hints = new RuntimeHints();
        new VardeRuntimeHints().registerHints(hints, getClass().getClassLoader());
        return hints;
    }
}
