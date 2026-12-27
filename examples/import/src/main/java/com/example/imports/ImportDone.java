package com.example.imports;

import java.sql.PreparedStatement;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Runs once for each import, when all its lines have finished: removes the products that were not in the file. */
@Component
public class ImportDone implements TopicHandler<Void> {

    public static final TopicRef<Void> TOPIC = TopicRef.keyOnly("import-done");

    private static final Logger log = LoggerFactory.getLogger(ImportDone.class);

    @Override
    public TopicRef<Void> topic() {
        return TOPIC;
    }

    @Override
    public Decision handle(Task<Void> task) {
        BatchSummary lines = task.batchSummary();
        if (!lines.allSucceeded()) {
            // A product whose line could not be read looks just like one that is gone, so keep them all
            log.warn("Import {}: {} of {} lines failed. Nothing is removed", lines.batchId(), lines.deadLettered(), lines.total());
            return Decision.success();
        }
        task.onCommit(conn -> {
            try (PreparedStatement delete = conn.prepareStatement("DELETE FROM product WHERE batch < ?")) {
                delete.setLong(1, lines.batchId());
                log.info("Import {}: {} products, and {} removed", lines.batchId(), lines.total(), delete.executeUpdate());
            }
        });
        return Decision.success();
    }
}
