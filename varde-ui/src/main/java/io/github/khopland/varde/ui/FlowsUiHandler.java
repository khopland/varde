package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;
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

import io.github.khopland.varde.ReproJson;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.workflow.ReplayResult;
import io.github.khopland.varde.workflow.RunSnapshot;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.SignalDelivery;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkPreview;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchedValue;
import io.github.khopland.varde.workflow.WorkflowAdmin.RevisionConflictException;
import io.github.khopland.varde.workflow.WorkflowAdmin.RewindCompensationPolicy;
import io.github.khopland.varde.workflow.WorkflowError;
import java.util.LinkedHashMap;

import org.jspecify.annotations.Nullable;

/** HTTP handler for {@code /api/flows/*} endpoints backed by {@link WorkflowAdmin}. */
final class FlowsUiHandler implements UiEndpoint {

    private static final int MAX_JOURNAL = 1000;
    private static final int MAX_RELATED = 200;
    private static final int MAX_PAYLOAD_PREVIEW_BYTES = 16 * 1024;
    private static final String RUNS = "/api/flows/runs";
    private static final String SNAPSHOT = "/snapshot";
    private static final String REPRO = "/repro";
    private static final String UNIQUE_VIOLATION = "23505";

    private final VardeWorkflows flows;
    private final ReproRedactor reproRedactor;
    private final boolean allowUnredactedRepro;

    FlowsUiHandler(VardeWorkflows flows, ReproRedactor reproRedactor, boolean allowUnredactedRepro) {
        this.flows = flows;
        this.reproRedactor = reproRedactor;
        this.allowUnredactedRepro = allowUnredactedRepro;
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
        if (!call.path().startsWith(RUNS + "/")) {
            return null;
        }
        String rest = call.path().substring(RUNS.length() + 1);
        int slash = rest.indexOf('/');
        String suffix = slash < 0 ? "" : rest.substring(slash);
        if (slash >= 0 && !SNAPSHOT.equals(suffix) && !REPRO.equals(suffix)) {
            return null;
        }
        UUID runId = parseUuid(slash < 0 ? rest : rest.substring(0, slash));
        if (runId == null) {
            return UiAnswer.error(400, "bad run id");
        }
        if (SNAPSHOT.equals(suffix)) {
            return snapshot(runId, call.user());
        }
        if (REPRO.equals(suffix)) {
            return repro(runId, call);
        }
        return detail(runId, call.user().seesPayloads()).map(run -> UiAnswer.ok(UiJson.write(run))).orElse(UiAnswer.NOT_FOUND);
    }

    private UiAnswer repro(UUID runId, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        boolean unredacted = "none".equalsIgnoreCase(call.param("redact"));
        if (unredacted && !allowUnredactedRepro) {
            return UiAnswer.error(403, "unredacted_repro_disabled");
        }
        ReproOptions options = unredacted
            ? ReproOptions.unredacted()
            : ReproOptions.defaults().withRedactor(reproRedactor);
        return admin().exportRepro(runId, options)
            .map(bundle -> UiAnswer.ok(UiJson.write(new TasksUiHandler.ReproExportDto(
                bundle.suggestedFileName(),
                bundle.redaction().profile(),
                bundle.redaction().redactedPaths(),
                bundle.toJson()
            ))))
            .orElse(UiAnswer.NOT_FOUND);
    }

    /** The run's input and journal as text, for a test of new code: payloads, so only for those who may see them. */
    private UiAnswer snapshot(UUID runId, UiUser user) {
        if (!user.seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        return admin().snapshot(runId).map(snapshot -> UiAnswer.ok(UiJson.write(new SnapshotDto(
            fileName(snapshot), snapshot.text())))).orElse(UiAnswer.NOT_FOUND);
    }

    private static String fileName(RunSnapshot snapshot) {
        String name = (snapshot.workflowName() + "-" + snapshot.businessKey()).replaceAll("[^A-Za-z0-9._-]+", "_");
        return name.substring(0, Math.min(name.length(), 100)) + ".run";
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
            String workflow = run.run().workflowName();
            ReplayResult replay = admin.replay(runId).orElse(null);
            return new RunDetailDto(RunDto.of(run.run()), text(payloads, "input", null), text(payloads, "output", null),
                run.journal().stream().limit(MAX_JOURNAL).map(e -> new JournalDto(e.stepPath(), branchOf(e.stepPath()),
                    e.kind().name(), e.name(), e.status().name(), e.durationMs(),
                    text(payloads, "step/" + e.stepPath(), e.contentType()), e.createdAt(), e.source())).toList(),
                run.state().stream().map(s -> new StateDto(s.stateKey(),
                    text(payloads, "state/" + s.stateKey(), s.contentType()), s.updatedAt())).toList(),
                run.signals().stream().limit(MAX_RELATED).map(s -> new SignalDto(s.id(), s.signalName(), s.dedupKey(),
                    text(payloads, "signal/" + s.id(), s.contentType()), s.receivedAt(), s.consumedAt(), s.consumedStepPath()))
                    .toList(),
                admin.runs(children).stream().map(RunDto::of).toList(),
                admin.signalNames(workflow).orElse(List.of()),
                replay == null ? null : new ReplayDto(replay.resumesAt(), replay.patches(), replay.problems()));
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
                case "reset" -> {
                    String step = call.param("step");
                    yield step == null ? UiAnswer.error(400, "step is required") : updated(admin.resetToStep(runId, step));
                }
                case "signal" -> signal(admin, runId, call);
                case "fork/preview" -> previewFork(admin, runId, call);
                case "fork" -> forkRun(admin.by(call.user().name()), runId, call);
                case "patch-resume" -> patchResume(admin.by(call.user().name()), runId, call);
                default -> null;
            };
        } catch (RevisionConflictException e) {
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "revision_conflict"));
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_request"));
        } catch (IllegalStateException e) {
            if (e.getCause() instanceof SQLException sql && UNIQUE_VIOLATION.equals(sql.getSQLState())) {
                return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "business_key_in_use"));
            }
            return UiAnswer.error(409, Objects.requireNonNullElse(e.getMessage(), "conflict"));
        }
    }

    private static UiAnswer previewFork(WorkflowAdmin admin, UUID runId, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        ParsedTimeTravel req = parseTimeTravelRequest(call.body());
        ForkPreview preview = req.inPlace()
            ? admin.previewPatch(runId, req.toPatchOptions())
            : admin.previewFork(runId, req.toForkOptions());
        return UiAnswer.ok(UiJson.write(preview));
    }

    private static UiAnswer forkRun(WorkflowAdmin admin, UUID runId, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        ParsedTimeTravel req = parseTimeTravelRequest(call.body());
        ForkResult result = admin.forkFromStep(runId, req.toForkOptions());
        return UiAnswer.ok(UiJson.write(result));
    }

    private static UiAnswer patchResume(WorkflowAdmin admin, UUID runId, UiCall call) {
        if (!call.user().seesPayloads()) {
            return UiAnswer.error(403, "forbidden");
        }
        ParsedTimeTravel req = parseTimeTravelRequest(call.body());
        PatchResult result = admin.patchAndResume(runId, req.toPatchOptions());
        return UiAnswer.ok(UiJson.write(result));
    }

    private record ParsedTimeTravel(
        boolean inPlace,
        @Nullable String newBusinessKey,
        @Nullable String rewindToStep,
        Map<String, PatchedValue> stepOverrides,
        @Nullable PatchedValue inputOverride,
        boolean includeOpenSignals,
        @Nullable Long expectedRevision,
        RewindCompensationPolicy compensationPolicy,
        @Nullable String reason
    ) {
        ForkOptions toForkOptions() {
            return new ForkOptions(newBusinessKey, rewindToStep, stepOverrides, inputOverride,
                includeOpenSignals, expectedRevision, compensationPolicy, reason);
        }

        PatchOptions toPatchOptions() {
            return new PatchOptions(rewindToStep, stepOverrides, inputOverride,
                includeOpenSignals, expectedRevision, compensationPolicy, reason);
        }
    }

    private static ParsedTimeTravel parseTimeTravelRequest(@Nullable String body) {
        if (body == null || body.isBlank()) {
            return new ParsedTimeTravel(false, null, null, Map.of(), null, true, null,
                RewindCompensationPolicy.REJECT, null);
        }
        ReproJson.Obj obj = ReproJson.parse(body).asObj();
        boolean inPlace = obj.boolOrFalse("inPlace");
        String newBusinessKey = obj.stringOrNull("newBusinessKey");
        String rewindToStep = obj.stringOrNull("rewindToStep");
        ReproJson.Value incSignals = obj.get("includeOpenSignals");
        boolean includeOpenSignals = incSignals == null || incSignals instanceof ReproJson.Null || incSignals.asBool();
        Long expectedRevision = obj.longOrNull("expectedRevision");
        String policyRaw = obj.stringOrNull("compensationPolicy");
        RewindCompensationPolicy policy = policyRaw == null ? RewindCompensationPolicy.REJECT
            : RewindCompensationPolicy.valueOf(policyRaw.toUpperCase(Locale.ROOT));
        String reason = obj.stringOrNull("reason");
        Map<String, PatchedValue> overrides = new LinkedHashMap<>();
        ReproJson.Obj overridesObj = obj.objOrNull("stepOverrides");
        if (overridesObj != null) {
            overridesObj.fields().forEach((step, val) -> overrides.put(step, parsePatchedValue(val)));
        }
        ReproJson.Value inputVal = obj.get("inputOverride");
        PatchedValue inputOverride = inputVal == null || inputVal instanceof ReproJson.Null ? null : parsePatchedValue(inputVal);
        return new ParsedTimeTravel(inPlace, newBusinessKey, rewindToStep, overrides, inputOverride,
            includeOpenSignals, expectedRevision, policy, reason);
    }

    private static PatchedValue parsePatchedValue(ReproJson.Value val) {
        if (val instanceof ReproJson.Str s) {
            return PatchedValue.json(s.value());
        }
        ReproJson.Obj o = val.asObj();
        String ct = Objects.requireNonNullElse(o.stringOrNull("contentType"), "json");
        String valueType = o.stringOrNull("valueType");
        String text = o.stringOrNull("text");
        if ("null".equals(ct)) {
            return PatchedValue.ofNull();
        }
        if (text != null) {
            return new PatchedValue(ct, text.getBytes(StandardCharsets.UTF_8), valueType);
        }
        ReproJson.Value json = o.get("json");
        if (json != null && !(json instanceof ReproJson.Null)) {
            return new PatchedValue(ct, ReproJson.write(json).getBytes(StandardCharsets.UTF_8), valueType);
        }
        return PatchedValue.ofNull();
    }

    /** Sends the signal that {@code name} names, with the body as its payload: none if the body is empty. */
    private static UiAnswer signal(WorkflowAdmin admin, UUID runId, UiCall call) {
        String name = call.param("name");
        if (name == null) {
            return UiAnswer.error(400, "name is required");
        }
        String body = call.body();
        try {
            SignalDelivery delivery = admin.signal(runId, name.strip(),
                body == null || body.isBlank() ? null : body.getBytes(StandardCharsets.UTF_8), call.param("dedupKey"));
            return UiAnswer.done("delivery", delivery.name());
        } catch (IllegalArgumentException e) {
            return UiAnswer.error(400, Objects.requireNonNullElse(e.getMessage(), "bad_signal"));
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
        String id, String workflow, String businessKey, String status, long revision, int generation, int version, int failedActivations,
        boolean cancelRequested, @Nullable String cancelReason, @Nullable String parentRunId, @Nullable WorkflowError error,
        Instant createdAt, Instant updatedAt, @Nullable Instant finishedAt
    ) {
        static RunDto of(WorkflowAdmin.RunInfo r) {
            UUID parent = r.parentRunId();
            return new RunDto(r.id().toString(), r.workflowName(), r.businessKey(), r.status().name(), r.revision(), r.generation(),
                r.workflowVersion(), r.failedActivations(), r.cancelRequested(), r.cancelReason(),
                parent == null ? null : parent.toString(), r.error(), r.createdAt(), r.updatedAt(), r.finishedAt());
        }
    }

    record JournalDto(String stepPath, String branchPath, String kind, String name, String status, int durationMs,
                      @Nullable String payloadText, Instant createdAt, @Nullable String source) {}

    record StateDto(String key, @Nullable String payloadText, Instant updatedAt) {}

    record SignalDto(long id, String name, @Nullable String dedupKey, @Nullable String payloadText, Instant receivedAt,
                     @Nullable Instant consumedAt, @Nullable String consumedStepPath) {}

    /** Where the run would go on with the code of this node, and what of its journal that code does not fit. */
    record ReplayDto(List<String> resumesAt, Map<String, Boolean> patches, List<ReplayResult.Problem> problems) {}

    record SnapshotDto(String fileName, String snapshot) {}

    /** {@code signalNames} are those the workflow waits for; {@code replay} is null if this node does not have it. */
    record RunDetailDto(RunDto run, @Nullable String inputText, @Nullable String outputText, List<JournalDto> journal,
                        List<StateDto> state, List<SignalDto> signals, List<RunDto> children, List<String> signalNames,
                        @Nullable ReplayDto replay) {}
}
