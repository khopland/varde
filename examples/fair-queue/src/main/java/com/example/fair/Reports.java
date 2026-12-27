package com.example.fair;

import java.sql.PreparedStatement;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Renders the reports of all customers. One that orders thousands doesn't make the others wait. */
@Component
public class Reports implements TopicHandler<Reports.Report> {

    public static final TopicRef<Report> TOPIC = TopicRef.of("reports", Report.class);

    public record Report(long id, String customer) {}

    private final ReportRenderer renderer;

    public Reports(ReportRenderer renderer) {
        this.renderer = renderer;
    }

    @Override
    public TopicRef<Report> topic() {
        return TOPIC;
    }

    /** The customer is the key that workers are shared by. Without it, each report would be a key of its own. */
    static TaskDraft<Report> draft(long id, String customer) {
        return TaskDraft.builder(TOPIC, "report-" + id)
            .payload(new Report(id, customer))
            .fairnessKey(customer)
            .build();
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.FAIR)
            .concurrency(8)            // reports at once on this node
            .maxConcurrencyPerKey(4);  // reports at once for one customer, on all nodes together
    }

    @Override
    public Decision handle(Task<Report> task) throws InterruptedException {
        Report report = task.payload();
        renderer.render(report.customer(), report.id());
        task.onCommit(conn -> {
            try (PreparedStatement update = conn.prepareStatement("UPDATE report SET ready_at = now() WHERE id = ?")) {
                update.setLong(1, report.id());
                update.executeUpdate();
            }
        });
        return Decision.success();
    }
}
