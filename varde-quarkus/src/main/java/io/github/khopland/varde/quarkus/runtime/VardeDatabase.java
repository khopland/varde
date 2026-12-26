package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.Objects;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration.ConnectionValidator;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.quarkus.agroal.runtime.AgroalDataSourceUtil;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import jakarta.inject.Singleton;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;
import org.jspecify.annotations.Nullable;

/** Varde's data source, in the ways that Varde uses it. */
@Singleton
public final class VardeDatabase {
    private final String name;
    private final AgroalDataSource application;
    private final SuspendingDataSource own;
    private final JtaTransactionBinding transactions;
    private volatile @Nullable AgroalDataSource heartbeats;

    VardeDatabase(VardeBuildTimeConfig config, TransactionManager manager, TransactionSynchronizationRegistry registry) {
        this.name = config.dataSource().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        this.application = AgroalDataSourceUtil.dataSourceInstance(name).get();
        this.own = new SuspendingDataSource(application, manager);
        this.transactions = new JtaTransactionBinding(application, registry, name);
    }

    /** For work with a transaction of Varde's own. */
    public SuspendingDataSource own() {
        return own;
    }

    /** For work that joins the application's transaction. */
    JtaTransactionBinding transactions() {
        return transactions;
    }

    /** A pool of two connections, so that a busy application can't make the node look dead. */
    AgroalDataSource heartbeats(Duration nodeLease) {
        AgroalConnectionPoolConfiguration pool = application.getConfiguration().connectionPoolConfiguration();
        Duration wait = Duration.ofMillis(Math.clamp(nodeLease.toMillis() / 3, 1_000L, 10_000L));
        AgroalDataSource made = new io.agroal.pool.DataSource(new AgroalDataSourceConfigurationSupplier()
            .connectionPoolConfiguration(heartbeat -> heartbeat
                .connectionFactoryConfiguration(pool::connectionFactoryConfiguration)
                .exceptionSorter(pool.exceptionSorter())
                .connectionValidator(ConnectionValidator.defaultValidator())
                .idleValidationTimeout(Duration.ofSeconds(1))
                .acquisitionTimeout(wait)
                .minSize(0)
                .maxSize(2))
            .get());
        heartbeats = made;
        return made;
    }

    void close() {
        AgroalDataSource made = heartbeats;
        if (made != null) {
            made.close();
        }
    }

    @Override
    public String toString() {
        return "data source " + Objects.requireNonNull(name);
    }
}
