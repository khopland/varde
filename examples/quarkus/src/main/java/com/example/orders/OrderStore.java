package com.example.orders;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.transaction.Transactional;

/** Stores orders with plain JDBC. */
@ApplicationScoped
public class OrderStore {

    private final DataSource database;
    private final Varde varde;

    OrderStore(DataSource database, Varde varde) {
        this.database = database;
        this.varde = varde;
    }

    void createTable(@Observes StartupEvent start) throws SQLException {
        try (Connection connection = database.getConnection(); Statement create = connection.createStatement()) {
            create.execute("CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, email text NOT NULL, cents int NOT NULL, status text NOT NULL)");
        }
    }

    /** The order and its task are written in one transaction, so there is never one without the other. */
    @Transactional(rollbackOn = Exception.class)
    public void place(Order order) throws SQLException {
        try (Connection connection = database.getConnection();
             PreparedStatement insert = connection.prepareStatement("INSERT INTO orders VALUES (?, ?, ?, 'PENDING')")) {
            insert.setString(1, order.id());
            insert.setString(2, order.email());
            insert.setInt(3, order.cents());
            insert.executeUpdate();
        }
        varde.push(OrderFulfillment.Topic.class, order.id(), order);
        if (order.cents() <= 0) {
            throw new IllegalArgumentException("An order costs more than nothing");
        }
    }

    public Optional<String> status(String id) throws SQLException {
        try (Connection connection = database.getConnection();
             PreparedStatement query = connection.prepareStatement("SELECT status FROM orders WHERE id = ?")) {
            query.setString(1, id);
            try (ResultSet row = query.executeQuery()) {
                return row.next() ? Optional.of(row.getString(1)) : Optional.empty();
            }
        }
    }

    public long count() throws SQLException {
        try (Connection connection = database.getConnection(); Statement query = connection.createStatement();
             ResultSet row = query.executeQuery("SELECT count(*) FROM orders")) {
            row.next();
            return row.getLong(1);
        }
    }
}
