package io.github.khopland.varde.ui;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import io.github.khopland.varde.flow.FlowAdmin;
import io.github.khopland.varde.flow.FlowError;
import io.github.khopland.varde.flow.RunStatus;
import io.github.khopland.varde.flow.VardeFlows;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;

/** HTTP handler for {@code /api/flows/*} endpoints backed by {@link FlowAdmin}. */
final class FlowsUiHandler implements FlowsUiEndpoint {

    private final VardeFlows flows;

    FlowsUiHandler(VardeFlows flows) {
        this.flows = flows;
    }

    @Override
    public boolean handleGet(HttpExchange ex, String path) throws IOException {
        if ("/api/flows/counts".equals(path)) {
            FlowAdmin admin = flows.admin();
            List<String> names = admin.registeredWorkflows();
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < names.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                String name = names.get(i);
                Map<RunStatus, Long> counts = admin.statusCounts(name);
                sb.append("{\"workflow\":").append(quote(name)).append(",\"counts\":{");
                int j = 0;
                for (Map.Entry<RunStatus, Long> e : counts.entrySet()) {
                    if (j++ > 0) {
                        sb.append(',');
                    }
                    sb.append(quote(e.getKey().name())).append(':').append(e.getValue());
                }
                sb.append("}}");
            }
            sb.append(']');
            UiHttp.sendJson(ex, 200, sb.toString());
            return true;
        }
        if ("/api/flows/runs".equals(path)) {
            String query = ex.getRequestURI().getRawQuery();
            FlowAdmin.RunQuery.Builder qb = FlowAdmin.RunQuery.builder();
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
            qb.offset(UiHttp.parseQueryInt(query, "offset", 0));
            List<FlowAdmin.RunInfo> runs = flows.admin().runs(qb.build());
            UiHttp.sendJson(ex, 200, encodeRuns(runs));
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
                FlowAdmin admin = flows.admin();
                Optional<FlowAdmin.RunInfo> info = admin.run(runId);
                if (info.isEmpty()) {
                    UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                    return true;
                }
                StringBuilder sb = new StringBuilder("{");
                sb.append("\"run\":").append(encodeRun(info.get()))
                    .append(",\"journal\":").append(encodeJournal(admin.journal(runId)))
                    .append(",\"signals\":").append(encodeSignals(admin.signals(runId)))
                    .append(",\"children\":").append(encodeRuns(admin.children(runId)))
                    .append('}');
                UiHttp.sendJson(ex, 200, sb.toString());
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
        boolean ok = switch (action) {
            case "revive" -> flows.admin().revive(runId);
            case "retry" -> flows.admin().retryFromFailure(runId);
            case "rerun" -> flows.admin().rerunFromStart(runId);
            case "terminate" -> flows.admin().terminate(runId, reason);
            case "cancel" -> flows.cancel(runId, reason);
            default -> false;
        };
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

    private static String encodeRuns(List<FlowAdmin.RunInfo> runs) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < runs.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(encodeRun(runs.get(i)));
        }
        return sb.append(']').toString();
    }

    private static String encodeRun(FlowAdmin.RunInfo r) {
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"id\":").append(quote(r.id().toString()))
            .append(",\"workflow\":").append(quote(r.workflowName()))
            .append(",\"businessKey\":").append(quote(r.businessKey()))
            .append(",\"status\":").append(quote(r.status().name()))
            .append(",\"generation\":").append(r.generation())
            .append(",\"version\":").append(r.workflowVersion())
            .append(",\"failedActivations\":").append(r.failedActivations())
            .append(",\"cancelRequested\":").append(r.cancelRequested())
            .append(",\"cancelReason\":").append(quoteOrNull(r.cancelReason()))
            .append(",\"parentRunId\":").append(r.parentRunId() == null ? "null" : quote(r.parentRunId().toString()))
            .append(",\"error\":").append(encodeError(r.error()))
            .append(",\"createdAt\":").append(quoteInstant(r.createdAt()))
            .append(",\"updatedAt\":").append(quoteInstant(r.updatedAt()))
            .append(",\"finishedAt\":").append(quoteInstant(r.finishedAt()))
            .append('}');
        return sb.toString();
    }

    private static String encodeJournal(List<FlowAdmin.JournalEntry> entries) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            FlowAdmin.JournalEntry e = entries.get(i);
            sb.append("{\"branchPath\":").append(quote(e.branchPath()))
                .append(",\"seq\":").append(e.seq())
                .append(",\"kind\":").append(quote(e.kind().name()))
                .append(",\"name\":").append(quote(e.name()))
                .append(",\"status\":").append(e.status())
                .append(",\"durationMs\":").append(e.durationMs())
                .append(",\"error\":").append(encodeError(e.error()))
                .append(",\"createdAt\":").append(quoteInstant(e.createdAt()))
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeSignals(List<FlowAdmin.SignalInfo> signals) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < signals.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            FlowAdmin.SignalInfo s = signals.get(i);
            sb.append("{\"id\":").append(s.id())
                .append(",\"name\":").append(quote(s.signalName()))
                .append(",\"dedupKey\":").append(quoteOrNull(s.dedupKey()))
                .append(",\"receivedAt\":").append(quoteInstant(s.receivedAt()))
                .append(",\"consumedAt\":").append(quoteInstant(s.consumedAt()))
                .append(",\"consumedSeq\":").append(s.consumedSeq() == null ? "null" : s.consumedSeq())
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeError(@Nullable FlowError err) {
        if (err == null) {
            return "null";
        }
        return "{\"type\":" + quote(err.type())
            + ",\"message\":" + quoteOrNull(err.message())
            + "}";
    }

    private static String quoteInstant(@Nullable Instant instant) {
        return instant == null ? "null" : quote(instant.toString());
    }

    private static String quoteOrNull(@Nullable String s) {
        return s == null ? "null" : quote(s);
    }

    private static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }
}
