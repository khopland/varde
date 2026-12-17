package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Appending to a published feed from workflow code, which replays. */
final class WorkflowPublishedFeedTest {

    interface OrderEvents extends PublishedFeed<String> {}

    interface ShipWorkflow extends WorkflowHandler<String, String> {}

    private final List<String> sent = new CopyOnWriteArrayList<>();
    private final List<String> refusals = new CopyOnWriteArrayList<>();
    private final AtomicReference<WorkflowHandler<String, String>> body = new AtomicReference<>();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .publish(OrderEvents.class, out -> out.to("list", events -> events.forEach(e -> sent.add(e.value()))))
        .build();
    private final OrderEvents orderEvents = feeds.publisher(OrderEvents.class);
    private final VardeFlows flows = VardeFlows.builder()
        .handler((ShipWorkflow) (flow, input) -> body.get().run(flow, input))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds).configure(flows));

    @Test
    void transactStepAppendsExactlyOnceAndABareAppendIsRefused() throws Exception {
        body.set((flow, input) -> {
            refuse();
            flow.run("step", this::refuse);
            flow.all(List.of(_branch -> {
                refuse();
                return "x";
            }));
            flow.transactVoid("shipped", conn -> orderEvents.on(conn).append(input, "shipped"));
            flow.sleep(Duration.ofHours(1));
            return input;
        });
        FlowTester tester = FlowTester.of(flows, ext.tester());
        RunHandle<String> run = tester.start(ShipWorkflow.class, "order-1", "order-1");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        tester.advance(Duration.ofHours(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);

        feeds.sink(OrderEvents.class, "list").pollNow();
        try (var _ = ext.tester().claimOnly("feed.order-events-to-list")) {
            ext.tester().awaitIdle();
        }
        assertThat(sent).containsExactly("shipped");
        assertThat(refusals).hasSizeGreaterThanOrEqualTo(4)
            .allSatisfy(message -> assertThat(message).contains("workflow code").contains("flow.transact"));
    }

    private void refuse() {
        try {
            orderEvents.append(null, "repeated");
        } catch (IllegalStateException e) {
            refusals.add(e.getMessage());
        }
    }
}
