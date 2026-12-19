package io.github.khopland.varde.ui;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.WorkflowError;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;

/** HTTP handler for {@code /api/flows/*} endpoints backed by {@link FlowAdmin}. */
final class FlowsUiHandler implements FlowsUiEndpoint {

    private static final int MAX_JOURNAL = 1000;
    private static final int MAX_RELATED = 200;
    private static final String UNIQUE_VIOLATION = "23505";

    private final VardeWorkflows flows;

    FlowsUiHandler(VardeWorkflows flows) {
        this.flows = flows;
    }

    private WorkflowAdmin admin() {
        return flows.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT);
    }

    @Override
    public List<String> registeredWorkflows() {
        return flows.admin().registeredWorkflows();
    }

    @Override
    public boolean handleGet(HttpExchange ex, String path) throws IOException {
        if ("/api/flows/runs".equals(path)) {
            String query = ex.getRequestURI().getRawQuery();
            WorkflowAdmin.RunQuery.Builder qb = WorkflowAdmin.RunQuery.builder();
            String wf = UiHttp.parseQueryParam(query, "workflow");
            if (wf != null && !wf.isBlank()) {
                qb.workflowName(wf);
            }
            String statusParam = UiHttp.parseQueryParam(query, "status");
            if (statusParam != null && !statusParam.isBlank()) {
                qb.status(RunStatus.valueOf(statusParam.trim().toUpperCase(Locale.ROOT)));
            }
            String key = UiHttp.parseQueryParam(query, "businessKey");
            if (key != null && !key.isBlank()) {
                qb.businessKeyPrefix(key);
            }
            qb.limit(UiHttp.parseQueryInt(query, "limit", 50));
            qb.offset(UiHttp.parseQueryOffset(query, "offset"));
            List<WorkflowAdmin.RunInfo> runs = admin().runs(qb.build());
            UiHttp.sendJson(ex, 200, UiJson.write(runs.stream().map(RunDto::of).toList()));
            return true;
        }
        if (path.startsWith("/api/flows/runs/")) {
            String rest = path.substring("/api/flows/runs/".length());
            if (!rest.isEmpty() && !rest.contains("/")) {
                UUID runId = parseUuid(rest);
                if (runId == null) {
                    UiHttp.sendJson(ex, 400, "{\"error\":\"bad run id\"}");
                    return true;
                }
                WorkflowAdmin admin = admin();
                Optional<WorkflowAdmin.RunInfo> info = admin.run(runId);
                if (info.isEmpty()) {
                    UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                    return true;
                }
                RunDetailDto detail = new RunDetailDto(
                    RunDto.of(info.get()),
                    admin.journal(runId, info.get().generation(), MAX_JOURNAL).stream().map(JournalDto::of).toList(),
                    admin.signals(runId, MAX_RELATED).stream().map(SignalDto::of).toList(),
                    admin.children(runId, MAX_RELATED).stream().map(RunDto::of).toList());
                UiHttp.sendJson(ex, 200, UiJson.write(detail));
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean handlePost(HttpExchange ex, String path) throws IOException {
        if (!path.startsWith("/api/flows/runs/")) {
            return false;
        }
        String rest = path.substring("/api/flows/runs/".length());
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            return false;
        }
        UUID runId = parseUuid(rest.substring(0, slash));
        if (runId == null) {
            UiHttp.sendJson(ex, 400, "{\"error\":\"bad run id\"}");
            return true;
        }
        String action = rest.substring(slash + 1);
        if (!List.of("revive", "retry", "rerun", "terminate", "cancel").contains(action)) {
            return false;
        }
        String reason = UiHttp.parseQueryParam(ex.getRequestURI().getRawQuery(), "reason");
        WorkflowAdmin admin = admin();
        boolean ok;
        try {
            ok = switch (action) {
                case "revive" -> admin.revive(runId);
                case "retry" -> admin.retryFromFailure(runId);
                case "rerun" -> admin.rerunFromStart(runId);
                case "terminate" -> admin.terminate(runId, reason);
                case "cancel" -> admin.cancel(runId, reason);
                default -> false;
            };
        } catch (IllegalStateException e) {
            if (e.getCause() instanceof SQLException sql && UNIQUE_VIOLATION.equals(sql.getSQLState())) {
                String message = Objects.requireNonNullElse(e.getMessage(), "business_key_in_use");
                UiHttp.sendJson(ex, 409, "{\"error\":" + UiJson.quote(message) + "}");
                return true;
            }
            throw e;
        }
        UiHttp.sendJson(ex, 200, "{\"updated\":" + ok + "}");
        return true;
    }

    private static @Nullable UUID parseUuid(String s) {
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** A run as the dashboard shows it. */
    record RunDto(
        String id,
        String workflow,
        String businessKey,
        String status,
        int generation,
        int version,
        int failedActivations,
        boolean cancelRequested,
        @Nullable String cancelReason,
        @Nullable String parentRunId,
        @Nullable ErrorDto error,
        Instant createdAt,
        Instant updatedAt,
        @Nullable Instant finishedAt
    ) {
        static RunDto of(WorkflowAdmin.RunInfo r) {
            UUID parent = r.parentRunId();
            return new RunDto(r.id().toString(), r.workflowName(), r.businessKey(), r.status().name(),
                r.generation(), r.workflowVersion(), r.failedActivations(), r.cancelRequested(), r.cancelReason(),
                parent == null ? null : parent.toString(), ErrorDto.of(r.error()),
                r.createdAt(), r.updatedAt(), r.finishedAt());
        }
    }

    record ErrorDto(String type, @Nullable String message) {
        static @Nullable ErrorDto of(@Nullable WorkflowError error) {
            return error == null ? null : new ErrorDto(error.type(), error.message());
        }
    }

    record JournalDto(
        String branchPath,
        int seq,
        String kind,
        String name,
        short status,
        @Nullable Integer durationMs,
        @Nullable ErrorDto error,
        Instant createdAt
    ) {
        static JournalDto of(WorkflowAdmin.JournalEntry e) {
            return new JournalDto(e.stepPath(), e.ordinal(), e.kind().name(), e.name(), e.status(), e.durationMs(),
                ErrorDto.of(e.error()), e.createdAt());
        }
    }

    record SignalDto(
        long id,
        String name,
        @Nullable String dedupKey,
        Instant receivedAt,
        @Nullable Instant consumedAt,
        @Nullable String consumedStepPath
    ) {
        static SignalDto of(WorkflowAdmin.SignalInfo s) {
            return new SignalDto(s.id(), s.signalName(), s.dedupKey(), s.receivedAt(), s.consumedAt(),
                s.consumedStepPath());
        }
    }

    record RunDetailDto(RunDto run, List<JournalDto> journal, List<SignalDto> signals, List<RunDto> children) {}
}
