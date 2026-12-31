package io.github.khopland.varde.spring;

import java.util.List;
import javax.sql.DataSource;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;

/**
 * Resolves the {@link DataSource} used by Varde when multiple {@code DataSource} beans exist:
 * explicit {@code varde.data-source} bean name, then {@link VardeDataSource}-qualified bean,
 * then the primary/unique {@code DataSource}.
 */
final class VardeDataSources {

    private VardeDataSources() {}

    static DataSource resolve(
        BeanFactory beanFactory,
        VardeProperties properties,
        ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource
    ) {
        String configuredName = properties.getDataSource();
        if (configuredName != null && !configuredName.isBlank()) {
            return beanFactory.getBean(configuredName.trim(), DataSource.class);
        }
        List<DataSource> qualified = qualifiedDataSource.orderedStream().toList();
        if (qualified.size() == 1) {
            return qualified.getFirst();
        }
        if (qualified.size() > 1) {
            throw new IllegalStateException("Multiple @VardeDataSource beans found (" + qualified.size()
                + "); keep only one @VardeDataSource bean or set varde.data-source=<bean-name>");
        }
        return defaultDataSource.getObject();
    }
}
