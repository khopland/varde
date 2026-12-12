package io.github.khopland.varde.spring;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.TestTask;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link VardeObserver#mdc} around a batch: only values every task agrees on are restored. */
class MdcBatchScopeTest {

    private final VardeObserver mdc = VardeObserver.mdc(List.of("tenant", "correlationId"));
    private final List<Task<String>> tasks = List.of(TestTask.of("a", "x"), TestTask.of("b", "y"));

    @AfterEach
    void clear() {
        MDC.clear();
    }

    @Test
    void sharedValuesAreRestoredAndDifferingOnesCleared() {
        MDC.put("correlationId", "outer");
        List<Map<String, String>> metas = List.of(
            Map.of("mdc.tenant", "acme", "mdc.correlationId", "c1"),
            Map.of("mdc.tenant", "acme", "mdc.correlationId", "c2"));

        try (VardeObserver.Scope _ = mdc.openBatchExecutionScope("t", tasks, metas)) {
            assertThat(MDC.get("tenant")).isEqualTo("acme");
            assertThat(MDC.get("correlationId")).isNull();
        }

        assertThat(MDC.get("tenant")).isNull();
        assertThat(MDC.get("correlationId")).isEqualTo("outer");
    }

    @Test
    void compositeForwardsBatchScopesAndClosesThemInReverse() {
        StringBuilder log = new StringBuilder();
        VardeObserver a = new VardeObserver() {
            @Override
            public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> t, List<Map<String, String>> m) {
                log.append("open-a ");
                return () -> log.append("close-a ");
            }
        };
        VardeObserver b = new VardeObserver() {
            @Override
            public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> t, List<Map<String, String>> m) {
                log.append("open-b ");
                return () -> log.append("close-b ");
            }
        };

        try (VardeObserver.Scope _ = VardeObserver.composite(List.of(a, b))
            .openBatchExecutionScope("t", tasks, List.of(Map.of(), Map.of()))) {
            log.append("run ");
        }

        assertThat(log.toString()).isEqualTo("open-a open-b run close-b close-a ");
    }
}
