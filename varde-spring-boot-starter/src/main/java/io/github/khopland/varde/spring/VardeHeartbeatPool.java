package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;

/**
 * Neutral holder for a dedicated Varde heartbeat {@link DataSource} with zero pool-implementation
 * types in its class or imports, keeping {@link VardeAutoConfiguration} Hikari-optional.
 */
public final class VardeHeartbeatPool implements DisposableBean {

    private final @Nullable DataSource dataSource;
    private final Runnable onClose;

    public VardeHeartbeatPool(@Nullable DataSource dataSource, Runnable onClose) {
        this.dataSource = dataSource;
        this.onClose = onClose;
    }

    public @Nullable DataSource dataSource() {
        return dataSource;
    }

    @Override
    public void destroy() {
        onClose.run();
    }
}
