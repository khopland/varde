package com.example.plain;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;

final class Signups {

    private final DataSource database;
    private final Varde varde;

    Signups(DataSource database, Varde varde) {
        this.database = database;
        this.varde = varde;
    }

    static void createTable(DataSource database) throws SQLException {
        try (Connection conn = database.getConnection(); Statement statement = conn.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS customer (email text PRIMARY KEY, welcomed_at timestamptz)");
        }
    }

    /** The customer and the mail to send are committed together, or neither is. False if the customer exists already. */
    boolean signUp(String email) throws SQLException {
        try (Connection conn = database.getConnection()) {
            conn.setAutoCommit(false); // the pool rolls back what isn't committed when the connection is closed
            try (PreparedStatement insert = conn.prepareStatement("INSERT INTO customer (email) VALUES (?) ON CONFLICT DO NOTHING")) {
                insert.setString(1, email);
                if (insert.executeUpdate() == 0) {
                    return false;
                }
            }
            Varde.Pusher tasks = varde.on(conn);
            tasks.push(TaskDraft.of(WelcomeMail.class, email, new WelcomeMail.Mail("Welcome, " + email)));
            conn.commit();
            tasks.afterCommit(); // wakes a worker at once. Without it, the mail waits for the next poll
            return true;
        }
    }
}
