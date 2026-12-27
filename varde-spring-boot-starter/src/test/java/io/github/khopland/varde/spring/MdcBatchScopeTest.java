package io.github.khopland.varde.spring;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.TestTask;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link VardeObserver#composite} forwards batch scopes and closes them in reverse order. */
class MdcBatchScopeTest {

    private final List<Task<String>> tasks = List.of(TestTask.of("a", "x"), TestTask.of("b", "y"));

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
