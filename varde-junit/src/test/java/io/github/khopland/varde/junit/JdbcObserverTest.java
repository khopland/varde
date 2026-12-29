package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class JdbcObserverTest {

    /** With one CPU, HikariCP may otherwise hang the JVM: see {@link JdbcObserver}. */
    @Test
    void aPoolGetsConnectionsBackFromThreadsThatAreNotInterrupted() throws Exception {
        List<Boolean> interrupted = new ArrayList<>();
        Connection pooled = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
            (_, method, _) -> {
                if (method.getName().equals("close")) {
                    interrupted.add(Thread.currentThread().isInterrupted());
                }
                return null;
            });
        Connection connection = JdbcObserver.wrap(pooled, _ -> {});
        connection.close();
        boolean stillInterrupted;
        Thread.currentThread().interrupt();
        try {
            connection.close();
        } finally {
            stillInterrupted = Thread.interrupted();
        }
        assertThat(interrupted).containsExactly(false, false);
        assertThat(stillInterrupted).as("the handler still hears of the interrupt").isTrue();
    }
}
