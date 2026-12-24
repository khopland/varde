package io.github.khopland.varde.ui;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.WorkflowError;

import org.jspecify.annotations.Nullable;

/** HTTP handler for {@code /api/flows/*} endpoints backed by {@link WorkflowAdmin}. */
final class FlowsUiHandler implements UiEndpoint {

    private static final int MAX_JOURNAL = 1000;
    private static final int MAX_RELATED = 200;
    private static final int MAX_PAYLOAD_PREVIEW_BYTES = 16 * 1024;
    private static final String RUNS = "/api/flows/runs";
    private static final String UNIQUE_VIOLATION = "23505";

    private final VardeWorkflows flows;

    FlowsUiHandler(VardeWorkflows flows) {
        this.flows = flows;
    }

    private WorkflowAdmin admin() {
        return flows.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT);
    }

    @Override
    public @Nullable UiAnswer get(UiCall call) {
        if ("/api/flows/counts".equals(call.path())) {
            return UiAnswer.ok(UiJson.write(counts()));
        }
        if (RUNS.equals(call.path())) {
            String status = call.param("status");
            WorkflowAdmin.RunQuery runs = WorkflowAdmin.RunQuery.all()
                .workflowName(call.param("workflow"))
                .businessKeyPrefix(call.param("businessKey"))
                .statuses(status == null ? List.of() : List.of(RunStatus.valueOf(status.strip().toUpperCase(Locale.ROOT))))
                .page(call.limit(50), UiHttp.parseQueryOffset(call.query(), "offset"));
            return UiAnswer.ok(UiJson.write(admin().runs(runs).stream().map(RunDto::of).toList()));
        }
        if (!call.path().startsWith(RUNS + "/") || call.path().indexOf('/', RUNS.length() + 1) >= 0) {
            return null;
        }
        UUID runId = parseUuid(call.path().substring(RUNS.length() + 1));
        if (runId == null) {
            return UiAnswer.error(400, "bad run id");
        }
        return detail(runId, call.user().seesPayloads()).map(run -> UiAnswer.ok(UiJson.write(run))).orElse(UiAnswer.NOT_FOUND);
    }

    /** Runs by status of every workflow that has runs, and of the registered ones that have none. */
    private List<CountsDto> counts() {
        WorkflowAdmin admin = admin();
        Map<String, Map<RunStatus, Long>> counts = new TreeMap<>(admin.statusCounts());
        admin.registeredWorkflows().forEach(workflow -> counts.putIfAbsent(workflow, Map.of()));
        return counts.entrySet().stream().map(e -> new CountsDto(e.getKey(), e.getValue())).toList();
    }

    private Optional<RunDetailDto> detail(UUID runId, boolean showPayloads) {
        WorkflowAdmin admin = admin();
        return admin.details(runId).map(run -> {
            Map<String, byte[]> payloads = showPayloads ? run.payloads() : Map.of();
            WorkflowAdmin.RunQuery children = WorkflowAdmin.RunQuery.all().parentRunId(runId).page(MAX_RELATED, 0);
            return new RunDetailDto(RunDto.of(run.run()), text(payloads, "input", null), text(payloads, "output", null),
                run.journal().stream().limit(MAX_JOURNAL).map(e -> new JournalDto(branchOf(e.stepPath()), e.kind().name(),
                    e.name(), e.status().name(), e.durationMs(), text(payloads, "step/" + e.stepPath(), e.contentType()),
                    e.createdAt())).toList(),
                run.state().stream().map(s -> new StateDto(s.stateKey(),
                    text(payloads, "state/" + s.stateKey(), s.contentType()), s.updatedAt())).toList(),
                run.signals().stream().limit(MAX_RELATED).map(s -> new SignalDto(s.id(), s.signalName(), s.dedupKey(),
                    text(payloads, "signal/" + s.id(), s.contentType()), s.receivedAt(), s.consumedAt(), s.consumedStepPath()))
                    .toList(),
                admin.runs(children).stream().map(RunDto::of).toList());
        });
    }

    /** The branch that a step is in: its path without its own name. */
    private static String branchOf(String stepPath) {
        return stepPath.substring(0, Math.max(0, stepPath.lastIndexOf('/')));
    }

    private static @Nullable String text(Map<String, byte[]> payloads, String name, @Nullable String contentType) {
        byte[] bytes = payloads.get(name);
        return bytes == null ? null
            : UiQueries.decodeTextPreview(Arrays.copyOf(bytes, Math.min(bytes.length, MAX_PAYLOAD_PREVIEW_BYTES)), contentType);
    }

    @Override
    public @Nullable UiAnswer post(UiCall call) {
        if (!call.path().startsWith(RUNS + "/")) {
            return null;
        }
        String rest = call.path().substring(RUNS.length() + 1);
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            return null;
        }
        UUID runId = parseUuid(rest.substring(0, slash));
        if (runId == null) {
            return UiAnswer.error(400, "bad run id");
        }
        WorkflowAdmin admin = admin();
        try {
            return switch (rest.substring(slash + 1)) {
                case "revive" -> updated(admin.revive(runId));
                case "retry" -> updated(admin.retryFromFailure(runId));
                case "rerun" -> updated(admin.rerunFromStart(runId));
                case "terminate" -> updated(admin.terminate(runId, call.reason()));
                case "cancel" -> updated(admin.cancel(runId, call.reason()));
                default -> null;
            };
        } catch (IllegalStateException e) {
            if (!(e.getCause() instanceof SQLException sql) || !UNIQUE_VIOLATION.equals(sql.getSQLState())) {
                throw e;
            }
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "business_key_in_use"));
        }
    }

    private static UiAnswer updated(boolean updated) {
        return UiAnswer.done("updated", updated);
    }

    private static @Nullable UUID parseUuid(String s) {
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    record CountsDto(String workflow, Map<RunStatus, Long> counts) {}

    /** A run as the dashboard shows it. */
    record RunDto(
        String id, String workflow, String businessKey, String status, int generation, int version, int failedActivations,
        boolean cancelRequested, @Nullable String cancelReason, @Nullable String parentRunId, @Nullable WorkflowError error,
        Instant createdAt, Instant updatedAt, @Nullable Instant finishedAt
    ) {
        static RunDto of(WorkflowAdmin.RunInfo r) {
            UUID parent = r.parentRunId();
            return new RunDto(r.id().toString(), r.workflowName(), r.businessKey(), r.status().name(), r.generation(),
                r.workflowVersion(), r.failedActivations(), r.cancelRequested(), r.cancelReason(),
                parent == null ? null : parent.toString(), r.error(), r.createdAt(), r.updatedAt(), r.finishedAt());
        }
    }

    record JournalDto(String branchPath, String kind, String name, String status, int durationMs, @Nullable String payloadText,
                      Instant createdAt) {}

    record StateDto(String key, @Nullable String payloadText, Instant updatedAt) {}

    record SignalDto(long id, String name, @Nullable String dedupKey, @Nullable String payloadText, Instant receivedAt,
                     @Nullable Instant consumedAt, @Nullable String consumedStepPath) {}

    record RunDetailDto(RunDto run, @Nullable String inputText, @Nullable String outputText, List<JournalDto> journal,
                        List<StateDto> state, List<SignalDto> signals, List<RunDto> children) {}
}
