package io.github.khopland.varde;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DiagnosticRendererTest {

    @Test
    void rendersPlainDiagnosticWithComparisonNotesFixesAndDocLink() {
        Diagnostic d = Diagnostic.error("VRD-E201", "topic \"orders\" options differ from database at settingsVersion 2")
            .location(Diagnostic.Location.Kind.DATABASE, "topic: orders", "schema \"varde\"")
            .comparison("ordering", "Code (this node)", "FAIR", "Database (stored)", "SINGULAR")
            .comparison("replaceable", "Code (this node)", "true", "Database (stored)", "false")
            .note("Varde refuses to overwrite stored topic options without a higher settingsVersion.")
            .fix("Bump settingsVersion to 3", "varde.topics.orders.settings-version=3", "properties")
            .doc("docs/tasks.md#options")
            .build();

        String plain = d.renderPlain();
        assertThat(plain)
            .contains("error[VRD-E201]: topic \"orders\" options differ from database at settingsVersion 2")
            .contains("--> topic: orders (schema \"varde\")")
            .contains("Code (this node)")
            .contains("Database (stored)")
            .contains("ordering")
            .contains("FAIR")
            .contains("SINGULAR")
            .contains("= note: Varde refuses to overwrite")
            .contains("= help: Bump settingsVersion to 3")
            .contains("varde.topics.orders.settings-version=3")
            .contains("= docs: docs/tasks.md#options")
            .doesNotContain("\u001B[");
    }

    @Test
    void rendersAnsiDiagnosticWithEscapeCodes() {
        Diagnostic d = Diagnostic.warning("VRD-W501", "maxDbInFlight (16) exceeds DataSource maximumPoolSize (10)")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.max-db-in-flight")
            .comparison("concurrency", "varde.max-db-in-flight", "16", "maximumPoolSize", "10")
            .fix("Increase pool size", "spring.datasource.hikari.maximum-pool-size=20", "properties")
            .build();

        String ansi = d.renderAnsi();
        assertThat(ansi)
            .contains("\u001B[")
            .contains("warning[VRD-W501]")
            .contains("varde.max-db-in-flight")
            .contains("spring.datasource.hikari.maximum-pool-size=20");
    }

    @Test
    void setupExceptionPreservesStructuredDiagnosticAndBackwardCompatibleAccessors() {
        Diagnostic d = Diagnostic.error("VRD-E301", "topic \"mail\" is registered twice")
            .fix("Remove one registration")
            .build();

        VardeSetupException ex = new VardeSetupException(d);
        assertThat(ex.diagnostic()).isEqualTo(d);
        assertThat(ex.getMessage()).isEqualTo(d.renderPlain());
        assertThat(ex.problem()).contains("VRD-E301", "topic \"mail\" is registered twice");
        assertThat(ex.action()).contains("Remove one registration");
    }
}
