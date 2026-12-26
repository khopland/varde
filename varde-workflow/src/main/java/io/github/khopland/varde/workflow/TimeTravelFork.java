package io.github.khopland.varde.workflow;

import io.github.khopland.varde.ReproJson;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkPreview;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchedValue;
import io.github.khopland.varde.workflow.WorkflowAdmin.RevisionConflictException;
import io.github.khopland.varde.workflow.WorkflowAdmin.RewindCompensationPolicy;
import java.lang.reflect.Type;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Implements production time-travel workflow forking ({@link WorkflowAdmin#forkFromStep}) and in-place patching
 * ({@link WorkflowAdmin#patchAndResume}) with revision fencing, codec validation, compensation guards, and
 * {@link Replay} preflight verification.
 */
final class TimeTravelFork {

    private TimeTravelFork() {}

    private record Plan(
        RunRow source,
        Stored effectiveInput,
        List<Entry> keptEntries,
        List<String> keptSteps,
        List<String> droppedSteps,
        List<String> patchedSteps,
        List<String> warnings,
        List<ReplayResult.Problem> replayProblems,
        boolean blocked
    ) {}

    static ForkPreview previewFork(VardeWorkflows workflows, RunStore store, UUID sourceRunId, ForkOptions options) {
        Plan plan = buildPlan(workflows, store, sourceRunId, options.rewindToStep(), options.stepOverrides(),
            options.inputOverride(), options.includeOpenSignals(), options.expectedRevision(),
            options.compensationPolicy(), false);
        return toPreview(plan);
    }

    static ForkPreview previewPatch(VardeWorkflows workflows, RunStore store, UUID runId, PatchOptions options) {
        Plan plan = buildPlan(workflows, store, runId, options.rewindToStep(), options.stepOverrides(),
            options.inputOverride(), options.includeOpenSignals(), options.expectedRevision(),
            options.compensationPolicy(), true);
        return toPreview(plan);
    }

    static ForkResult forkFromStep(
        VardeWorkflows workflows, RunStore store, UUID sourceRunId, ForkOptions options, @Nullable String who
    ) {
        Plan plan = buildPlan(workflows, store, sourceRunId, options.rewindToStep(), options.stepOverrides(),
            options.inputOverride(), options.includeOpenSignals(), options.expectedRevision(),
            options.compensationPolicy(), false);
        if (plan.blocked()) {
            throw new IllegalArgumentException(String.join("; ", plan.warnings()));
        }
        Engine engine = workflows.engine();
        Instant now = engine.now();
        UUID newRunId = RunStore.newId(now);
        String businessKey = options.newBusinessKey() != null && !options.newBusinessKey().isBlank()
            ? options.newBusinessKey().strip()
            : plan.source().key + "#fork-" + newRunId.toString().substring(0, 8);

        List<Entry> finalEntries = new ArrayList<>(plan.keptEntries());
        finalEntries.add(provenanceEntry("/meta/fork", plan.source().id, plan.source().revision,
            options.rewindToStep(), plan.patchedSteps(), who, options.reason(), now));

        Journal journal = Journal.of(finalEntries);
        byte[] part1 = journal.unsaved().bytes();

        WorkflowOptions wfOptions = engine.options(plan.source().workflow);
        NewRun newRun = new NewRun(newRunId, plan.source().workflow, businessKey, wfOptions.keyUniqueness(),
            null, null, false, plan.source().version, null, plan.effectiveInput(), now, plan.source().headers);
        Message wakeUp = new Message(plan.source().workflow, newRunId, null);
        String auditDetail = "forked from " + plan.source().id + " (rev " + plan.source().revision + ") -> "
            + newRunId + (options.reason() != null ? ": " + options.reason() : "");

        try {
            store.insertForked(newRun, part1, List.of(wakeUp), who, auditDetail);
        } catch (VardeException e) {
            if (RunStore.KEY_TAKEN.equals(RunStore.sqlState(e))) {
                throw new IllegalStateException("Business key '" + businessKey + "' is already in use", e);
            }
            throw e;
        }
        return new ForkResult(newRunId, businessKey, plan.source().id, plan.source().revision,
            plan.keptSteps(), plan.patchedSteps());
    }

    static PatchResult patchAndResume(
        VardeWorkflows workflows, RunStore store, UUID runId, PatchOptions options, @Nullable String who
    ) {
        Plan plan = buildPlan(workflows, store, runId, options.rewindToStep(), options.stepOverrides(),
            options.inputOverride(), options.includeOpenSignals(), options.expectedRevision(),
            options.compensationPolicy(), true);
        if (plan.blocked()) {
            throw new IllegalArgumentException(String.join("; ", plan.warnings()));
        }
        Engine engine = workflows.engine();
        Instant now = engine.now();
        RunRow run = plan.source();

        List<Entry> finalEntries = new ArrayList<>(plan.keptEntries());
        finalEntries.add(provenanceEntry("/meta/patch/" + run.revision, run.id, run.revision,
            options.rewindToStep(), plan.patchedSteps(), who, options.reason(), now));

        Stored newInput = options.inputOverride() != null ? plan.effectiveInput() : null;
        if (newInput != null) {
            run.input = newInput;
        }
        run.replaceJournal(Journal.of(finalEntries));
        run.status = RunStatus.RUNNING;
        run.failures = 0;
        run.cancelRequested = false;
        run.cancelReason = null;
        run.error = null;
        run.output = null;

        Message wakeUp = new Message(run.workflow, run.id, null);
        String auditDetail = "patched run " + run.id + " at rev " + run.revision
            + (plan.patchedSteps().isEmpty() ? "" : " steps=" + String.join(",", plan.patchedSteps()))
            + (options.reason() != null ? ": " + options.reason() : "");

        try {
            store.savePatched(new Save(run, run.journal().unsaved(), now, null, newInput, List.of(),
                List.of(wakeUp), List.of(), List.of()), who, auditDetail);
        } catch (VardeException e) {
            String state = RunStore.sqlState(e);
            if (RunStore.FENCE_LOST.equals(state)) {
                throw new RevisionConflictException(
                    "Run " + runId + " changed concurrently (expected revision " + run.revision + ")", e);
            }
            if (RunStore.KEY_TAKEN.equals(state)) {
                throw new IllegalStateException("Another run already claims business key '" + run.key + "'", e);
            }
            throw e;
        }
        return new PatchResult(run.id, run.revision + 1, plan.keptSteps(), plan.patchedSteps());
    }

    private static Plan buildPlan(
        VardeWorkflows workflows,
        RunStore store,
        UUID runId,
        @Nullable String rewindToStep,
        Map<String, PatchedValue> stepOverrides,
        @Nullable PatchedValue inputOverride,
        boolean includeOpenSignals,
        @Nullable Long expectedRevision,
        RewindCompensationPolicy compensationPolicy,
        boolean inPlace
    ) {
        List<RunRow> loaded = store.load(List.of(runId));
        if (loaded.isEmpty()) {
            throw new IllegalArgumentException("Workflow run not found: " + runId);
        }
        RunRow source = loaded.getFirst();
        if (expectedRevision != null && source.revision != expectedRevision) {
            throw new RevisionConflictException(
                "Run " + runId + " is at revision " + source.revision + ", expected " + expectedRevision);
        }
        if (inPlace && !source.status.isTerminal() && source.status != RunStatus.STUCK) {
            throw new IllegalStateException(
                "In-place patchAndResume requires a STUCK or terminal run, but run " + runId + " is " + source.status
                    + "; use forkFromStep to branch from an active run");
        }

        List<Entry> all = source.journal().entries();
        List<String> warnings = new ArrayList<>();
        boolean blocked = false;

        // Collect all compensated step paths
        Set<String> compensatedSteps = new LinkedHashSet<>();
        for (Entry e : all) {
            if (e.kind() == EventKind.COMPENSATION && e.path().startsWith("/comp/")) {
                compensatedSteps.add(e.path().substring("/comp/".length()));
            }
        }

        // Determine truncation cutoff:
        // 1) If rewindToStep is set: keep steps strictly before rewindToStep.
        // 2) If stepOverrides are set: editing step N ALWAYS truncates steps strictly after N (preventing Strand branch drift).
        //    When rewindToStep is null and overrides exist, cut right after the earliest overridden step (or before failure).
        int cutoffIndex = computeCutoffIndex(all, rewindToStep, stepOverrides);

        Set<String> keptStepPaths = new LinkedHashSet<>();
        List<String> droppedSteps = new ArrayList<>();
        List<Entry> selected = new ArrayList<>();

        for (int i = 0; i < all.size(); i++) {
            Entry e = all.get(i);
            if (e.kind() == EventKind.COMPENSATION) {
                continue;
            }
            if (e.isLoose()) {
                if (e.isSignal() && !includeOpenSignals) {
                    continue;
                }
                selected.add(e);
                continue;
            }
            boolean keep = i < cutoffIndex
                && e.status() != StepStatus.FAILED
                && !Activation.UNCAUGHT.equals(e.ref());
            if (keep) {
                selected.add(e);
                if (e.path().indexOf(Journal.VALUE) < 0) {
                    keptStepPaths.add(e.path());
                }
            } else {
                if (e.path().indexOf(Journal.VALUE) < 0) {
                    droppedSteps.add(e.path());
                    if (e.kind() == EventKind.TRANSACT || e.kind() == EventKind.PUSH) {
                        warnings.add("Step '" + e.path() + "' (" + e.kind()
                            + ") was dropped and may re-execute side effects when the run resumes.");
                    }
                }
            }
        }

        selected = new ArrayList<>(Journal.reopened(all, selected));

        // Check compensated steps that fall inside the kept prefix
        List<String> keptCompensated = keptStepPaths.stream().filter(compensatedSteps::contains).toList();
        if (!keptCompensated.isEmpty()) {
            if (compensationPolicy == RewindCompensationPolicy.REJECT) {
                blocked = true;
                warnings.add("Cannot rewind past already-compensated steps " + keptCompensated
                    + " (set compensationPolicy=REEXECUTE_UNDONE to re-run them).");
            } else {
                warnings.add("Already-compensated steps " + keptCompensated
                    + " will be re-executed because their compensations already ran.");
                List<Entry> adjusted = new ArrayList<>(selected.size());
                for (Entry e : selected) {
                    if (!e.isLoose() && compensatedSteps.contains(Journal.stepOf(e))) {
                        if (e.source() != null) {
                            adjusted.add(e.with(StepStatus.PENDING, null, null));
                        }
                    } else {
                        adjusted.add(e);
                    }
                }
                selected = adjusted;
            }
        }

        // Handle child workflow entries in the kept prefix
        Set<String> doneChildren = new HashSet<>();
        for (Entry e : selected) {
            if (e.kind() == EventKind.CHILD_DONE) {
                doneChildren.add(e.path());
            }
        }
        if (!inPlace) {
            // For a fork, any CHILD_START whose child is still open must be marked FOREIGN so the fork polls it
            // (the child's parent_run_id points to the source run, not the fork).
            for (int i = 0; i < selected.size(); i++) {
                Entry e = selected.get(i);
                if (e.kind() == EventKind.CHILD_START && !doneChildren.contains(Journal.childPath(e.text()))) {
                    selected.set(i, e.with(e.status(), e.value(), Activation.FOREIGN));
                    warnings.add("Child workflow started at step '" + e.path()
                        + "' is still open; the fork will observe its outcome without taking ownership.");
                }
            }
        }

        // Apply input override and step overrides with codec validation
        WorkflowDefinition<?, ?> definition = workflows.definitions().get(source.workflow);
        Values values = workflows.engine().values();

        Stored effectiveInput = source.input;
        if (inputOverride != null) {
            effectiveInput = toValidatedStored("input", inputOverride, source.input,
                definition == null ? null : definition.descriptor().inputType().type(), values);
        }

        List<String> patchedSteps = new ArrayList<>();
        if (!stepOverrides.isEmpty()) {
            Map<String, Entry> originalByPath = new LinkedHashMap<>();
            for (Entry e : all) {
                if (!e.isLoose()) {
                    originalByPath.putIfAbsent(e.path(), e);
                }
            }
            for (Map.Entry<String, PatchedValue> patch : stepOverrides.entrySet()) {
                String stepPath = patch.getKey();
                PatchedValue pv = patch.getValue();
                Entry orig = originalByPath.get(stepPath);
                if (orig == null) {
                    throw new IllegalArgumentException("Step '" + stepPath + "' does not exist in run " + runId);
                }
                Stored patched = toValidatedStored("step '" + stepPath + "'", pv, orig.value(), null, values);
                Entry replacement = new Entry(orig.path(), orig.kind(), StepStatus.OK, orig.at(),
                    orig.durationMs(), orig.name(), patched, orig.kind() == EventKind.PARALLEL ? orig.ref() : null);
                int existingIdx = indexOfPath(selected, stepPath);
                if (existingIdx >= 0) {
                    selected.set(existingIdx, replacement);
                } else {
                    // Patching the step at rewindToStep itself records it as OK so execution resumes right after it
                    selected.add(replacement);
                    keptStepPaths.add(stepPath);
                    droppedSteps.remove(stepPath);
                }
                patchedSteps.add(stepPath);
            }
        }

        // Drop /child/* loose entries whose CHILD_START was dropped
        Set<String> keptChildPaths = new HashSet<>();
        for (Entry e : selected) {
            if (e.kind() == EventKind.CHILD_START) {
                keptChildPaths.add(Journal.childPath(e.text()));
            }
        }
        selected.removeIf(e -> e.kind() == EventKind.CHILD_DONE && !keptChildPaths.contains(e.path()));

        // Run non-executing Replay.of(...) preflight if this node has the WorkflowDefinition
        List<ReplayResult.Problem> replayProblems = List.of();
        if (definition != null) {
            RunRow candidate = new RunRow(source.id, source.workflow, source.key, source.parent, source.parentWorkflow,
                source.version, source.startsAt, effectiveInput);
            candidate.headers = source.headers;
            candidate.generation = source.generation;
            candidate.status = RunStatus.RUNNING;
            candidate.replaceJournal(Journal.of(selected));
            ReplayResult preflight = Replay.of(definition, values, RunSnapshot.of(candidate));
            replayProblems = preflight.problems();
            if (!replayProblems.isEmpty()) {
                for (ReplayResult.Problem p : replayProblems) {
                    warnings.add("Replay check [" + p.kind() + "] at '" + p.stepPath() + "': " + p.message());
                }
            }
        }

        return new Plan(source, effectiveInput, selected, List.copyOf(keptStepPaths), List.copyOf(droppedSteps),
            List.copyOf(patchedSteps), List.copyOf(warnings), replayProblems, blocked);
    }

    private static int computeCutoffIndex(
        List<Entry> all, @Nullable String rewindToStep, Map<String, PatchedValue> stepOverrides
    ) {
        int cutoff = all.size();
        if (rewindToStep != null) {
            int found = -1;
            for (int i = 0; i < all.size(); i++) {
                Entry e = all.get(i);
                String step = Journal.stepOf(e);
                if (step.equals(rewindToStep) || step.startsWith(rewindToStep + "/") || step.startsWith(rewindToStep + "[")) {
                    found = i;
                    break;
                }
            }
            if (found < 0) {
                throw new IllegalArgumentException("Step '" + rewindToStep + "' not found in run journal");
            }
            cutoff = found;
        }
        // Editing step N always truncates steps strictly after N to prevent Strand branch drift
        for (String overriddenStep : stepOverrides.keySet()) {
            for (int i = 0; i < all.size(); i++) {
                Entry e = all.get(i);
                if (!e.isLoose() && e.path().equals(overriddenStep)) {
                    cutoff = Math.min(cutoff, i + 1);
                    break;
                }
            }
        }
        return cutoff;
    }

    private static int indexOfPath(List<Entry> entries, String path) {
        for (int i = 0; i < entries.size(); i++) {
            Entry e = entries.get(i);
            if (!e.isLoose() && e.path().equals(path)) {
                return i;
            }
        }
        return -1;
    }

    private static Stored toValidatedStored(
        String what, PatchedValue patch, @Nullable Stored original, @Nullable Type knownType, Values values
    ) {
        String valueType = patch.valueType() != null ? patch.valueType()
            : (original != null ? original.type() : null);
        byte[] bytes = patch.bytes() == null ? new byte[0] : patch.bytes();
        Stored candidate = new Stored(valueType, patch.contentType(), bytes);

        // Validate decoding before writing so malformed JSON/types fail fast with 400
        if (!"null".equals(patch.contentType())) {
            Type targetType = knownType;
            if (targetType == null && valueType != null) {
                try {
                    targetType = Class.forName(valueType);
                } catch (ClassNotFoundException ignored) {
                    // Class not on this node; skip typed decode check
                }
            }
            if (targetType != null) {
                try {
                    values.decode(what, candidate, targetType);
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException("Patched value for " + what + " failed codec validation: "
                        + e.getMessage(), e);
                }
            } else if ("json".equals(patch.contentType())) {
                try {
                    ReproJson.parse(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Patched JSON for " + what + " is invalid: " + e.getMessage(), e);
                }
            }
        }
        return candidate;
    }

    private static Entry provenanceEntry(
        String path, UUID sourceRunId, long sourceRevision, @Nullable String rewindToStep,
        List<String> patchedSteps, @Nullable String who, @Nullable String reason, Instant at
    ) {
        ReproJson.Obj meta = ReproJson.Obj.builder()
            .put("sourceRunId", sourceRunId.toString())
            .put("sourceRevision", sourceRevision)
            .put("rewindToStep", rewindToStep)
            .put("patchedSteps", new ReproJson.Arr(patchedSteps.stream().<ReproJson.Value>map(ReproJson.Str::new).toList()))
            .put("by", who)
            .put("reason", reason)
            .build();
        return new Entry(path, EventKind.STATE, StepStatus.OK, at, 0, null,
            new Stored(null, "json", ReproJson.write(meta).getBytes(java.nio.charset.StandardCharsets.UTF_8)), null);
    }

    private static ForkPreview toPreview(Plan plan) {
        boolean valid = !plan.blocked() && plan.replayProblems().isEmpty();
        return new ForkPreview(
            plan.source().id, plan.source().revision, plan.source().workflow, plan.source().key,
            plan.keptSteps(), plan.droppedSteps(), plan.patchedSteps(),
            plan.warnings(), plan.replayProblems(), valid
        );
    }
}
