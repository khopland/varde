package io.github.khopland.varde.junit;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;
import org.jspecify.annotations.Nullable;

/**
 * Captures committed pushes and evaluates task outcome, dead-letter, and lineage assertions for
 * {@link VardeTester}.
 */
final class TesterAssertions {

    private final List<VardeEngine> engines;
    private final List<VardeTester.CapturedPush<?>> captured = new CopyOnWriteArrayList<>();
    private final VardeEngine.PushCaptureListener captureListener = this::capture;

    TesterAssertions(List<VardeEngine> engines) {
        this.engines = engines;
    }

    void attach() {
        for (VardeEngine engine : engines) {
            engine.testHooks().addPushCaptureListener(captureListener);
        }
    }

    void detach() {
        for (VardeEngine engine : engines) {
            engine.testHooks().removePushCaptureListener(captureListener);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void capture(String topicName, List<? extends TaskDraft<?>> drafts, List<PushResult> results) {
        for (int i = 0; i < drafts.size(); i++) {
            captured.add(new VardeTester.CapturedPush(topicName, drafts.get(i), results.get(i)));
        }
    }

    List<VardeTester.CapturedPush<?>> captured() {
        return List.copyOf(captured);
    }

    /** The drafts captured for {@code topicName}, typed as its payload, which every push to it had. */
    @SuppressWarnings("unchecked")
    <T> List<TaskDraft<T>> pushedTo(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        List<TaskDraft<T>> out = new ArrayList<>();
        for (VardeTester.CapturedPush<?> c : captured) {
            if (c.topicName().equals(topicName)) {
                out.add((TaskDraft<T>) c.draft());
            }
        }
        return List.copyOf(out);
    }

    <T> List<@Nullable T> pushedPayloads(String topicName) {
        List<TaskDraft<T>> drafts = pushedTo(topicName);
        List<@Nullable T> out = new ArrayList<>(drafts.size());
        for (TaskDraft<T> d : drafts) {
            out.add(d.payload());
        }
        return out;
    }

    List<String> pushedIdentifiers(String topicName) {
        return pushedTo(topicName).stream().map(TaskDraft::identifier).toList();
    }

    void assertPushed(String topicName, int expectedCount) {
        List<String> idents = pushedIdentifiers(topicName);
        if (idents.size() != expectedCount) {
            throw new AssertionError("Expected " + expectedCount + " committed push(es) to '" + topicName
                + "', but got " + idents.size() + (idents.isEmpty() ? "" : " (identifiers: " + idents + ")"));
        }
    }

    void clearCaptured() {
        captured.clear();
    }

    VardeAdmin.TaskSummary task(String topicName, String identifier) {
        return findTask(topicName, identifier).orElseThrow(() -> new AssertionError(
            "No task '" + identifier + "' on topic '" + topicName + "'"));
    }

    Optional<VardeAdmin.TaskSummary> findTask(String topicName, String identifier) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(identifier, "identifier");
        for (VardeAdmin.TaskSummary t : engines.getFirst().admin().searchByIdentifier(identifier, 1_000)) {
            if (t.topic().equals(topicName)) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    VardeAdmin.TaskSummary assertState(String topicName, String identifier, String expected) {
        VardeAdmin.TaskSummary t = task(topicName, identifier);
        if (!expected.equals(t.state())) {
            throw new AssertionError("Expected task '" + identifier + "' on '" + topicName + "' to be " + expected
                + " but it is " + t.state() + " (failures=" + t.failures() + ", claims=" + t.claims()
                + (t.lastError() != null ? ", lastError=" + t.lastError() : "") + ")");
        }
        return t;
    }

    VardeAdmin.TaskSummary assertDeadLettered(String topicName, String identifier, Predicate<String> error) {
        Objects.requireNonNull(error, "error");
        VardeAdmin.TaskSummary t = assertState(topicName, identifier, "dead_letter");
        String lastError = t.lastError();
        if (lastError == null || !error.test(lastError)) {
            throw new AssertionError("Task '" + identifier + "' on '" + topicName
                + "' was dead-lettered, but its error did not match: " + lastError);
        }
        return t;
    }

    VardeAdmin.TaskSummary assertFiltered(String topicName, String identifier, String reason) {
        Objects.requireNonNull(reason, "reason");
        return assertReason(assertState(topicName, identifier, "filtered"), topicName, identifier, "was filtered", reason);
    }

    VardeAdmin.TaskSummary assertSuspended(String topicName, String identifier, String reason) {
        Objects.requireNonNull(reason, "reason");
        return assertReason(assertState(topicName, identifier, "suspended"), topicName, identifier, "is suspended", reason);
    }

    /** Checks the reason a filtered or suspended task keeps as its last error; {@code state} says which it is. */
    private static VardeAdmin.TaskSummary assertReason(
        VardeAdmin.TaskSummary t, String topicName, String identifier, String state, String reason
    ) {
        if (!reason.equals(t.lastError())) {
            throw new AssertionError("Task '" + identifier + "' on '" + topicName
                + "' " + state + " with reason '" + t.lastError() + "', expected '" + reason + "'");
        }
        return t;
    }

    void assertNoDeadLetters() {
        VardeAdmin admin = engines.getFirst().admin();
        List<String> found = new ArrayList<>();
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            collectDeadLetters(admin, info.name(), found);
        }
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters, but found: " + found);
        }
    }

    void assertNoDeadLetters(String topicName) {
        List<String> found = new ArrayList<>();
        collectDeadLetters(engines.getFirst().admin(), Objects.requireNonNull(topicName, "topicName"), found);
        if (!found.isEmpty()) {
            throw new AssertionError("Expected no dead letters on '" + topicName + "', but found: " + found);
        }
    }

    private static void collectDeadLetters(VardeAdmin admin, String topic, List<String> out) {
        for (VardeAdmin.DeadLetterTask d : admin.topic(topic).deadLetters(10)) {
            out.add(topic + "/" + d.identifier() + " (" + d.lastError() + ")");
        }
    }

    List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        return engines.getFirst().testHooks().lineage(rootTaskId);
    }
}
