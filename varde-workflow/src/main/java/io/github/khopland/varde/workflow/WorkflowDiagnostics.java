package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * Lazily formats a concise snapshot of a workflow run's status, journal, signals, state, and children for assertion failures.
 */
final class WorkflowDiagnostics {

    private static final int MAX_JOURNAL = 25;
    private static final int MAX_SIGNALS = 10;
    private static final int MAX_CHILDREN = 10;

    private WorkflowDiagnostics() {}

    static String format(RunHandle<?> handle) {
        StringBuilder sb = new StringBuilder(512);
        sb.append("\n--- Workflow Run Snapshot ---");
        try {
            RunStore store = handle.operations().store();
            Optional<WorkflowAdmin.RunDetails> detailsOpt = WorkflowAdmin.details(store, handle.id());
            if (detailsOpt.isEmpty()) {
                sb.append("\nRun ").append(handle.id()).append(" not found in database.");
            } else {
                WorkflowAdmin.RunDetails details = detailsOpt.get();
                WorkflowAdmin.RunInfo info = details.run();
                sb.append("\nRun: ").append(info.workflowName()).append('/').append(info.businessKey())
                    .append(" (id=").append(info.id()).append(')')
                    .append("\nStatus: ").append(info.status())
                    .append(" (generation=").append(info.generation())
                    .append(", failedActivations=").append(info.failedActivations()).append(')');
                if (info.error() != null) {
                    sb.append("\nError: ").append(info.error().type()).append(": ").append(info.error().message());
                }
                if (info.cancelReason() != null) {
                    sb.append("\nCancel/terminate reason: ").append(info.cancelReason());
                }
                if (info.status() == RunStatus.WAITING) {
                    Set<String> awaited = awaitedSignals(handle);
                    if (!awaited.isEmpty()) {
                        sb.append("\nAwaiting signals: ").append(awaited);
                    }
                }
                appendJournal(sb, details.journal());
                appendSignals(sb, details.signals());
                if (!details.state().isEmpty()) {
                    List<String> keys = details.state().stream().map(WorkflowAdmin.StateEntry::stateKey).toList();
                    sb.append("\nPublished state: ").append(keys);
                }
                List<WorkflowAdmin.RunInfo> children = store.list(
                    WorkflowAdmin.RunQuery.all().parentRunId(handle.id()).page(MAX_CHILDREN, 0));
                if (!children.isEmpty()) {
                    sb.append("\nChildren (").append(children.size()).append("):");
                    for (WorkflowAdmin.RunInfo child : children) {
                        sb.append("\n  ").append(child.workflowName()).append('/').append(child.businessKey())
                            .append(" [").append(child.status()).append(']');
                    }
                }
            }
        } catch (RuntimeException e) {
            sb.append("\n(could not collect full workflow diagnostics: ")
                .append(e.getClass().getSimpleName()).append(": ").append(e.getMessage()).append(')');
        }
        sb.append("\n-----------------------------");
        return sb.toString();
    }

    static Set<String> awaitedSignals(RunHandle<?> handle) {
        RunStore store = handle.operations().store();
        Engine engine = handle.operations().engine();
        List<RunRow> rows = store.load(List.of(handle.id()));
        if (rows.isEmpty()) {
            return Set.of();
        }
        RunRow row = rows.getFirst();
        WorkflowDefinition<?, ?> definition = engine.definition(row.workflow);
        if (definition == null) {
            return Set.of();
        }
        return Replay.awaitedSignals(definition, engine.values(), RunSnapshot.of(row));
    }

    private static void appendJournal(StringBuilder sb, List<WorkflowAdmin.JournalEntry> journal) {
        if (journal.isEmpty()) {
            sb.append("\nJournal: (empty)");
            return;
        }
        int total = journal.size();
        int start = Math.max(0, total - MAX_JOURNAL);
        sb.append("\nJournal (").append(total);
        if (start > 0) {
            sb.append(", showing last ").append(total - start);
        }
        sb.append("):");
        for (int i = start; i < total; i++) {
            WorkflowAdmin.JournalEntry e = journal.get(i);
            sb.append("\n  [").append(e.status()).append("] ")
                .append(e.kind()).append(' ').append(e.stepPath());
            if (!e.name().equals(e.stepPath())) {
                sb.append(" (").append(e.name()).append(')');
            }
            if (e.durationMs() > 0) {
                sb.append(' ').append(e.durationMs()).append("ms");
            }
        }
    }

    private static void appendSignals(StringBuilder sb, List<WorkflowAdmin.SignalInfo> signals) {
        if (signals.isEmpty()) {
            return;
        }
        int shown = Math.min(signals.size(), MAX_SIGNALS);
        sb.append("\nSignals (").append(signals.size()).append("):");
        for (int i = 0; i < shown; i++) {
            WorkflowAdmin.SignalInfo s = signals.get(i);
            sb.append("\n  ").append(s.signalName());
            if (s.dedupKey() != null) {
                sb.append(" dedupKey=").append(s.dedupKey());
            }
            sb.append(s.consumedAt() != null ? " [consumed at " + s.consumedStepPath() + "]" : " [pending]");
        }
    }

    static boolean matchesErrorType(@Nullable WorkflowError error, Class<? extends Throwable> expectedType) {
        if (error == null) {
            return false;
        }
        String type = error.type();
        return expectedType.getName().equals(type) || expectedType.getSimpleName().equals(type);
    }
}
