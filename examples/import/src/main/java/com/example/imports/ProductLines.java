package com.example.imports;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.pipeline.Pipeline;
import io.github.khopland.varde.pipeline.PipelineHandler;

import org.springframework.stereotype.Component;

/** Saves the products in the lines of a file, each a {@code sku;name;cents}, a few hundred with one round trip. */
@Component
public class ProductLines implements PipelineHandler<String> {

    public static final TopicRef<String> TOPIC = TopicRef.of("product-lines", String.class);

    record Product(String sku, String name, int cents) {}

    @Override
    public TopicRef<String> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.batchSize(500).concurrency(4);
    }

    @Override
    public Pipeline<String> pipeline(Pipeline.Builder<String> steps) {
        return steps
            .withEach("read", (task, ctx) -> {
                String[] fields = task.payload().split(";");
                if (fields.length != 3 || !fields[2].matches("\\d{1,9}")) {
                    // Trying again doesn't help
                    return Decision.deadLetter(new IllegalArgumentException("Not a product: " + task.payload()));
                }
                ctx.register(task, Product.class, new Product(fields[0], fields[1], Integer.parseInt(fields[2])));
                return Decision.success();
            })
            .onCommitBatch("save", ProductLines::save)
            .build();
    }

    /** Runs in the transaction that finishes the tasks. If one product can't be saved, the others still are. */
    private static void save(Connection conn, List<Task<String>> tasks, Pipeline.Context ctx) throws SQLException {
        try (PreparedStatement upsert = conn.prepareStatement("""
            INSERT INTO product (sku, name, cents, batch) VALUES (?, ?, ?, ?)
            ON CONFLICT (sku) DO UPDATE SET name = excluded.name, cents = excluded.cents, batch = excluded.batch
            WHERE product.batch <= excluded.batch -- an old import that is still running doesn't undo a new one
            """)) {
            // In the same order everywhere, so that two transactions never wait for each other's products
            List<Task<String>> sorted = tasks.stream()
                .sorted(Comparator.comparing(task -> ctx.require(task, Product.class).sku()))
                .toList();
            for (Task<String> task : sorted) {
                Product product = ctx.require(task, Product.class);
                upsert.setString(1, product.sku());
                upsert.setString(2, product.name());
                upsert.setInt(3, product.cents());
                upsert.setLong(4, Objects.requireNonNull(task.batchId()));
                upsert.addBatch();
            }
            upsert.executeBatch();
        }
    }
}
