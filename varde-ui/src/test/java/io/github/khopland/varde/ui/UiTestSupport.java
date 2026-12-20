package io.github.khopland.varde.ui;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import io.github.khopland.varde.junit.VardeExtension;

final class UiTestSupport {

    private UiTestSupport() {}

    /**
     * Drops the tables by which {@code UiQueries} detects the optional modules, as on a node that installed only the
     * core. The test kit's databases come with every module on the class path.
     */
    static void dropModuleTables(VardeExtension ext) throws SQLException {
        String schema = ext.varde().schema();
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("DROP TABLE " + schema + ".workflow_run, " + schema + ".feed, " + schema + ".schedule CASCADE");
        }
    }
}
