package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tasks that wait for a signal, with a timeout. */
class SignalTest {

    static final TopicRef<String> ORDER = TopicRef.of("sig-order", String.class);
    static final TopicRef<String> KEYED = TopicRef.of("sig-keyed", String.class);
    static final TopicRef<String> PLAIN = TopicRef.of("sig-plain", String.class);

    static final SignalRef<String> PAID = SignalRef.of(ORDER, "paid", String.class);
    static final SignalRef<Integer> WEIGHED = SignalRef.of(ORDER, "weighed", Integer.class);
    static final SignalRef<Void> SHIPPED = SignalRef.keyOnly(ORDER, "shipped");
    static final SignalRef<Void> GO = SignalRef.keyOnly(KEYED, "go");
    static final SignalRef<Void> NOT_INDEXED = SignalRef.keyOnly(PLAIN, "go");

    private static final Duration TIMEOUT = Duration.ofDays(3);
    private static final RetryPolicy RETRIES =
        RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(5).withJitter(0.0);

    /** With the content type in what it reads, as one that knows several versions has to look at that. */
    private static final PayloadCodec<Integer> GRAMS = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "grams-v2";
        }

        @Override
        public byte[] encode(Integer grams) {
            return grams.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Integer decode(byte[] bytes) {
            throw new AssertionError("without the content type");
        }

        @Override
        public Integer decode(byte[] bytes, String contentType) {
            assertThat(contentType).isEqualTo("grams-v2");
            return Integer.valueOf(new String(bytes, StandardCharsets.UTF_8));
        }
    };

    /** What each attempt saw. */
    private final List<String> seen = new CopyOnWriteArrayList<>();
    private final List<TaskEvent.Waiting> waits = new CopyOnWriteArrayList<>();
    private volatile TaskHandler<String> handler = this::waitUntilPaid;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .codecs(PayloadCodecs.chain(List.of(PayloadCodecs.builtIn(), type -> type.type() == Integer.class ? GRAMS : null)))
        .handler(on(ORDER, o -> o.replaceable(true).retryPolicy(RETRIES), task -> handler.handle(task)))
        .handler(on(KEYED, o -> o.replaceable(true).ordering(Ordering.SINGULAR), task -> {
            seen.add(task.payload() + " " + name(task.signal(GO)));
            return "first".equals(task.payload()) && task.signal(GO) instanceof Signal.NotYet<Void> _
                ? Decision.waitFor(GO, TIMEOUT) : Decision.success();
        }))
        .handler(on(PLAIN, _ -> {}, _ -> Decision.waitFor(NOT_INDEXED, TIMEOUT)))
        .observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Waiting waiting) {
                    waits.add(waiting);
                }
            }
        }));

    private static TopicHandler<String> on(
        TopicRef<String> topic, Consumer<TopicOptions.Builder> options, TaskHandler<String> handler
    ) {
        return new TopicHandler<>() {
            @Override
            public TopicRef<String> topic() {
                return topic;
            }

            @Override
            public void configure(TopicOptions.Builder builder) {
                options.accept(builder);
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                return handler.handle(task);
            }
        };
    }

    private static String name(Signal<?> signal) {
        return switch (signal) {
            case Signal.NotYet<?> _ -> "not yet";
            case Signal.Received<?>(var value) -> "received " + value;
            case Signal.TimedOut<?> _ -> "timed out";
        };
    }

    private Decision waitUntilPaid(Task<String> task) {
        Signal<String> paid = task.signal(PAID);
        seen.add(name(paid));
        return paid instanceof Signal.NotYet<String> _ ? Decision.waitFor(PAID, TIMEOUT) : Decision.success();
    }

    private Varde varde() {
        return ext.varde();
    }

    private void push(String identifier) {
        varde().push(ORDER, identifier, "x");
    }

    private void drain() {
        ext.tester().drain(ORDER);
    }

    private String state(String identifier) {
        return ext.tester().task(ORDER, identifier).state();
    }

    @Test
    void aTaskWaitsUntilItIsSignalled() {
        push("a");
        push("b");
        drain();
        assertThat(seen).containsExactly("not yet", "not yet");
        assertThat(state("a")).isEqualTo("scheduled");

        assertThat(varde().signal(PAID, "a", "50 kr")).isOne();
        drain();

        assertThat(seen).containsExactly("not yet", "not yet", "received 50 kr");
        ext.tester().assertSucceeded(ORDER, "a");
        assertThat(ext.tester().task(ORDER, "a").failures()).isZero();
        assertThat(state("b")).isEqualTo("scheduled");
        assertThat(waits).hasSize(2).allSatisfy(w -> assertThat(w.signal()).isEqualTo("paid"));
    }

    @Test
    void aTaskThatWaitsInVainIsToldSo() {
        push("a");
        drain();
        ext.advanceClock(TIMEOUT.minusSeconds(1));
        drain();
        assertThat(seen).containsExactly("not yet");

        ext.advanceClock(Duration.ofSeconds(2));
        drain();
        assertThat(seen).containsExactly("not yet", "timed out");
        ext.tester().assertSucceeded(ORDER, "a");
    }

    /** Or else a retry could undo what the attempt before it has done because of the timeout. */
    @Test
    void aSignalThatComesAfterTheTimeoutIsRefused() {
        List<Integer> told = new CopyOnWriteArrayList<>();
        handler = task -> {
            Decision decision = waitUntilPaid(task);
            if (task.signal(PAID) instanceof Signal.TimedOut<String> _ && task.failures() == 0) {
                told.add(varde().signal(PAID, "a", "late"));
                return Decision.retry(new IllegalStateException("the first try to cancel the order fails"));
            }
            return decision;
        };
        push("a");
        drain();
        ext.advanceClock(TIMEOUT.plusSeconds(1));
        drain();
        assertThat(told).containsExactly(0);
        assertThat(seen).containsExactly("not yet", "timed out", "timed out");
        ext.tester().assertSucceeded(ORDER, "a");
    }

    /** As when a payment provider calls back before the attempt that asked it for the money has ended. */
    @Test
    void aSignalThatComesWhileTheTaskRunsIsNotLost() {
        handler = task -> {
            Decision decision = waitUntilPaid(task);
            if (decision instanceof Decision.WaitFor) {
                assertThat(varde().signal(PAID, task.identifier(), "at once")).isOne();
            }
            return decision;
        };
        push("a");
        drain();
        assertThat(seen).containsExactly("not yet", "received at once");
        ext.tester().assertSucceeded(ORDER, "a");
    }

    @Test
    void aSignalThatComesBeforeTheFirstAttemptIsThereFromTheStart() {
        varde().push(TaskDraft.builder(ORDER, "a").payload("x").delay(Duration.ofHours(1)).build());
        assertThat(varde().signal(PAID, "a", "early")).isOne();
        assertThat(state("a")).as("a signal it does not wait for does not wake it").isEqualTo("scheduled");
        drain();
        assertThat(seen).containsExactly("received early");
    }

    /** As when the first attempt only asks for the payment, and doesn't think that the answer may be there already. */
    @Test
    void aSignalThatTheHandlerHasNotLookedAtDoesNotGetLost() {
        handler = task -> {
            if (seen.isEmpty()) {
                seen.add("asks");
                return Decision.waitFor(PAID, TIMEOUT);
            }
            return waitUntilPaid(task);
        };
        push("a");
        assertThat(varde().signal(PAID, "a", "early")).isOne();
        drain();
        assertThat(seen).containsExactly("asks", "received early");
        ext.tester().assertSucceeded(ORDER, "a");
        assertThat(ext.tester().task(ORDER, "a").failures()).isZero();
    }

    /** Or else it would run again and again without a delay, or lose the signal. */
    @Test
    void aHandlerThatNeverLooksAtItsSignalFailsUntilItIsCorrected() {
        handler = _ -> {
            seen.add("waits");
            return Decision.waitFor(PAID, TIMEOUT);
        };
        push("a");
        varde().signal(PAID, "a", "early");
        drain();
        long dead = ext.tester().assertDeadLettered(ORDER, "a",
            error -> error.contains("waits for the signal 'paid', which the task has got")).taskId();
        assertThat(seen).as("one more chance at once, and then the 5 attempts of the topic").hasSize(6);
        assertThat(ext.tester().task(ORDER, "a").failures()).isEqualTo(5);

        seen.clear();
        handler = this::waitUntilPaid;
        varde().admin().tasks(dead).revive();
        drain();
        assertThat(seen).containsExactly("received early");
    }

    /** Then a signal only says when to look, and the task may wait for the next one without having read the last. */
    @Test
    void aHandlerMayLookInItsOwnTablesInsteadOfAtTheSignal() {
        AtomicInteger parcels = new AtomicInteger();
        AtomicInteger whileItRuns = new AtomicInteger();
        handler = task -> {
            int there = parcels.get();
            seen.add(there + " of 4");
            if (whileItRuns.getAndSet(0) == 1) {
                parcels.incrementAndGet();
                varde().signal(PAID, task.identifier(), "one more");
            }
            return there < 4 ? Decision.waitFor(PAID, TIMEOUT) : Decision.success();
        };
        push("a");
        drain();
        parcels.set(1);
        varde().signal(PAID, "a", "one");
        drain();
        assertThat(state("a")).isEqualTo("scheduled");
        parcels.set(2);
        whileItRuns.set(1);
        varde().signal(PAID, "a", "two");
        drain();
        assertThat(state("a")).isEqualTo("scheduled");
        parcels.set(4);
        varde().signal(PAID, "a", "four");
        drain();
        assertThat(seen).containsExactly("0 of 4", "1 of 4", "2 of 4", "3 of 4", "4 of 4");
        ext.tester().assertSucceeded(ORDER, "a");
        assertThat(ext.tester().task(ORDER, "a").failures()).isZero();
    }

    @Test
    void aSignalSurvivesACoalescingPush() {
        varde().coalesce(ORDER, "a", "x");
        assertThat(varde().signal(PAID, "a", "early")).isOne();
        varde().coalesce(ORDER, "a", "y");
        drain();
        assertThat(seen).containsExactly("received early");
    }

    @Test
    void theCodecOfASignalIsToldTheContentType() {
        handler = task -> {
            seen.add(name(task.signal(WEIGHED)));
            return task.signal(WEIGHED) instanceof Signal.NotYet<Integer> _ ? Decision.waitFor(WEIGHED, TIMEOUT) : Decision.success();
        };
        push("a");
        drain();
        assertThat(varde().signal(WEIGHED, "a", 250)).isOne();
        drain();
        assertThat(seen).containsExactly("not yet", "received 250");
    }

    @Test
    void aSignalMayBeAsLargeAsTheLimitAndNoLarger() {
        push("a");
        String largest = "x".repeat(48 * 1024);
        assertThat(varde().signal(PAID, "a", largest)).isOne();
        assertThatThrownBy(() -> varde().signal(PAID, "a", largest + "x")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("takes 49153 bytes, and may take 49152");
        drain();
        assertThat(seen).containsExactly("received " + largest);
    }

    @Test
    void aSignalWithoutATaskReachesNobody() {
        assertThat(varde().signal(PAID, "nobody", "x")).isZero();
        push("a");
        varde().signal(PAID, "a", "x");
        drain();
        assertThat(varde().signal(PAID, "a", "again")).as("it has finished").isZero();
    }

    @Test
    void theLatestValueWinsAndEveryTaskOfTheIdentifierGetsIt() {
        push("a");
        push("a");
        assertThat(varde().signal(PAID, "a", "1")).isEqualTo(2);
        assertThat(varde().signal(PAID, "a", "2")).isEqualTo(2);
        drain();
        assertThat(seen).containsExactly("received 2", "received 2");
    }

    /** What an attempt has seen stays, so a handler can start from the top each time, and wait for one signal after the other. */
    @Test
    void aTaskCanWaitForOneSignalAfterAnother() {
        handler = task -> {
            seen.add(name(task.signal(PAID)) + ", " + name(task.signal(SHIPPED)));
            if (task.signal(PAID) instanceof Signal.NotYet<String> _) {
                return Decision.waitFor(PAID, TIMEOUT);
            }
            return task.signal(SHIPPED) instanceof Signal.NotYet<Void> _ ? Decision.waitFor(SHIPPED, TIMEOUT) : Decision.success();
        };
        push("a");
        push("b");
        drain();
        varde().signal(PAID, "a", "50 kr");
        drain();
        varde().signal(SHIPPED, "a");
        ext.advanceClock(TIMEOUT.plusSeconds(1));
        drain();
        varde().signal(SHIPPED, "b");
        drain();
        assertThat(seen.subList(0, 3)).containsExactly("not yet, not yet", "not yet, not yet", "received 50 kr, not yet");
        assertThat(seen.subList(3, seen.size())).containsExactlyInAnyOrder("received 50 kr, received null", "timed out, not yet",
            "timed out, received null");
    }

    @Test
    void aTaskCanWaitForTheNextSignalOfTheSameName() {
        handler = task -> {
            seen.add(name(task.signal(PAID)));
            return task.signal(PAID) instanceof Signal.Received<String>(var value) && "last".equals(value)
                ? Decision.success() : Decision.waitFor(PAID, TIMEOUT);
        };
        push("a");
        drain();
        varde().signal(PAID, "a", "first");
        drain();
        assertThat(state("a")).as("it does not get the first one again").isEqualTo("scheduled");
        varde().signal(PAID, "a", "first");
        drain();
        varde().signal(PAID, "a", "last");
        drain();
        assertThat(seen).containsExactly("not yet", "received first", "received first", "received last");
    }

    @Test
    void aRetryStillHasTheSignal() {
        handler = task -> {
            waitUntilPaid(task);
            return task.signal(PAID) instanceof Signal.Received<String> _ && task.failures() == 0
                ? Decision.retry(new IllegalStateException("shipping is down")) : waitUntilPaid(task);
        };
        push("a");
        varde().signal(PAID, "a", "50 kr");
        drain();
        ext.advanceClock(Duration.ofSeconds(2));
        drain();
        assertThat(seen).isNotEmpty().allMatch("received 50 kr"::equals);
        ext.tester().assertSucceeded(ORDER, "a");
    }

    @Test
    void aSignalJoinsTheTransactionOfItsSender() throws Exception {
        push("a");
        drain();
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThat(varde().on(conn).signal(PAID, "a", "rolled back")).isOne();
            conn.rollback();
            drain();
            assertThat(seen).containsExactly("not yet");

            Varde.Pusher pusher = varde().on(conn);
            assertThat(pusher.signal(PAID, "a", "committed")).isOne();
            conn.commit();
            pusher.afterCommit();
        }
        drain();
        assertThat(seen).containsExactly("not yet", "received committed");
    }

    @Test
    void aWaitingTaskHoldsBackItsKeyOnASingularTopic() {
        varde().push(KEYED, "k", "first");
        varde().push(KEYED, "k", "second");
        ext.tester().drain(KEYED);
        assertThat(seen).containsExactly("first not yet");
        long second = ext.tester().task(KEYED, "k").taskId();
        assertThat(messages(second)).anyMatch(m -> m.contains("waits for the signal 'go'"));

        assertThat(varde().signal(GO, "k")).isEqualTo(2);
        ext.tester().drain(KEYED);
        assertThat(seen).containsExactly("first not yet", "first received null", "second received null");
    }

    @Test
    void explainSaysWhatATaskWaitsFor() {
        push("a");
        drain();
        assertThat(messages(ext.tester().task(ORDER, "a").taskId())).singleElement().asString()
            .startsWith("It waits for the signal 'paid', until ");
        assertThat(ext.tester().task(ORDER, "a").lastError()).isNull();
    }

    private List<String> messages(long task) {
        return varde().admin().explain(task).orElseThrow().reasons().stream().map(TaskExplanation.Reason::message).toList();
    }

    /** It is neither signalled nor out of time, so it waits again. */
    @Test
    void whoeverRunsAWaitingTaskNowOnlyWakesIt() {
        push("a");
        drain();
        assertThat(varde().admin().tasks(ext.tester().task(ORDER, "a").taskId()).runNow()).isOne();
        drain();
        assertThat(seen).containsExactly("not yet", "not yet");
        assertThat(state("a")).isEqualTo("scheduled");
        varde().signal(PAID, "a", "50 kr");
        drain();
        ext.tester().assertSucceeded(ORDER, "a");
    }

    @Test
    void aDeadLetterKeepsItsSignals() {
        handler = task -> {
            Decision decision = waitUntilPaid(task);
            return task.revivedFrom() == null ? Decision.deadLetter(new IllegalStateException("bug")) : decision;
        };
        push("a");
        varde().signal(PAID, "a", "50 kr");
        drain();
        varde().admin().tasks(ext.tester().assertDeadLettered(ORDER, "a").taskId()).revive();
        drain();
        assertThat(seen).containsExactly("received 50 kr", "received 50 kr");
    }

    /** The old signals answered the old payload: a payment of the wrong order, or nobody who paid it in time. */
    @Test
    void aDeadLetterWithANewPayloadStartsWithoutSignals() {
        handler = task -> {
            Decision decision = waitUntilPaid(task);
            return "x".equals(task.payload()) && decision.equals(Decision.success())
                ? Decision.deadLetter(new IllegalStateException("wrong address")) : decision;
        };
        push("paid");
        push("late");
        drain();
        varde().signal(PAID, "paid", "50 kr");
        drain();
        ext.advanceClock(TIMEOUT.plusSeconds(1));
        drain();
        assertThat(seen).containsExactly("not yet", "not yet", "received 50 kr", "timed out");
        for (String order : List.of("paid", "late")) {
            seen.clear();
            long dead = ext.tester().assertDeadLettered(ORDER, order).taskId();
            varde().admin().reviveWithPayload(ORDER, dead, "y").orElseThrow();
            drain();
            assertThat(seen).as(order).containsExactly("not yet");
            assertThat(varde().signal(PAID, order, "60 kr")).as(order).isOne();
            drain();
            assertThat(seen).as(order).containsExactly("not yet", "received 60 kr");
        }
    }

    @Test
    void aWaitThatCannotEndWellIsRefused() {
        varde().push(PLAIN, "a", "x");
        ext.tester().drain(PLAIN);
        ext.tester().assertDeadLettered(PLAIN, "a", error -> error.contains("replaceable"));

        handler = _ -> Decision.waitFor(GO, TIMEOUT);
        push("a");
        drain();
        ext.tester().assertDeadLettered(ORDER, "a", error -> error.contains("never gets it"));

        handler = task -> {
            task.signal(GO);
            return Decision.success();
        };
        push("b");
        drain();
        ext.tester().assertDeadLettered(ORDER, "b", error -> error.contains("never gets it"));
        assertThatThrownBy(() -> varde().signal(NOT_INDEXED, "a")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replaceable(true)");
        assertThatThrownBy(() -> varde().signal(PAID, "a", "x".repeat(50_000))).hasMessageContaining("Send less");
        assertThatThrownBy(() -> Decision.waitFor(PAID, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SignalRef.keyOnly(ORDER, "not a name")).isInstanceOf(IllegalArgumentException.class);
    }

    /** Whatever the handler does before it waits is done again after a crash, and the signal stays. */
    @Test
    void itSurvivesEveryCrash() {
        handler = task -> {
            varde().signal(PAID, task.identifier(), "50 kr");
            return waitUntilPaid(task);
        };
        ext.tester().assertSurvivesEveryCrash(run -> TaskDraft.of(ORDER, "crash-" + run, "x"),
            run -> ext.tester().assertSucceeded(ORDER, "crash-" + run));
    }

    /** No poll and no clock may be what gets the task going. */
    @Test
    void theWorkersAreWokenAtOnce() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        CountDownLatch paid = new CountDownLatch(1);
        CountDownLatch raced = new CountDownLatch(1);
        AtomicReference<Varde> sender = new AtomicReference<>();
        TaskHandler<String> hands = task -> switch (task.signal(PAID)) {
            case Signal.NotYet<String> _ -> {
                if ("race".equals(task.identifier())) {
                    Objects.requireNonNull(sender.get()).signal(PAID, "race", "x");
                }
                yield Decision.waitFor(PAID, TIMEOUT);
            }
            case Signal.Received<String> _ -> {
                ("race".equals(task.identifier()) ? raced : paid).countDown();
                yield Decision.success();
            }
            case Signal.TimedOut<String> _ -> throw new AssertionError();
        };
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde node = Varde.builder(db.dataSource())
                 .handler(on(ORDER, o -> o.replaceable(true).pollInterval(Duration.ofMinutes(5))
                     .listeningPollInterval(Duration.ofMinutes(5)), hands))
                 .observer(new VardeObserver() {
                     @Override
                     public void onEvent(TaskEvent event) {
                         if (event instanceof TaskEvent.Waiting) {
                             waiting.countDown();
                         }
                     }
                 })
                 .build()) {
            sender.set(node);
            node.start();
            node.push(ORDER, "a", "x");
            assertThat(waiting.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(node.signal(PAID, "a", "50 kr")).isOne();
            assertThat(paid.await(20, TimeUnit.SECONDS)).isTrue();

            node.push(ORDER, "race", "x");
            assertThat(raced.await(20, TimeUnit.SECONDS)).as("signalled before it waited").isTrue();
        }
    }

    @Test
    void aHandlerThatWaitsCanBeTestedWithoutADatabase() throws Exception {
        TaskHandler<String> hands = this::waitUntilPaid;
        TestTask<String> task = TestTask.of(ORDER, "a", "x");
        VardeAssertions.assertThat(task.run(hands)).isWaitingFor(PAID).isWaitingFor(PAID, TIMEOUT);
        assertThat(task.withSignal(PAID, "50 kr").run(hands)).isEqualTo(Decision.success());
        assertThat(task.withTimedOut(PAID).withHeaders(Map.of()).run(hands)).isEqualTo(Decision.success());
        assertThat(seen).containsExactly("not yet", "received 50 kr", "timed out");
        assertThatThrownBy(() -> VardeAssertions.assertThat(Decision.success()).isWaitingFor(PAID)).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> VardeAssertions.assertThat(task.run(hands)).isWaitingFor(PAID, Duration.ofDays(1)))
            .isInstanceOf(AssertionError.class);
    }
}
