package io.github.khopland.varde.pipeline;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.extension.ClaimContextRegistration;

/** The steps declared so far, shared by the builders that add to the same pipeline. */
final class PipelineSteps<T> {

    private final List<String> stepNames = new ArrayList<>();
    private final List<PipelineRuntime.Node<T>> nodes = new ArrayList<>();
    private final Set<Class<?>> requiredContexts = new LinkedHashSet<>();
    private final List<ClaimContextRegistration<?>> localContexts = new ArrayList<>();
    private final int[] stepCounter;
    private int defaultStepConcurrency = Pipeline.DEFAULT_STEP_CONCURRENCY;
    private boolean hasBatchCommit;

    PipelineSteps() {
        this(new int[]{0});
    }

    private PipelineSteps(int[] stepCounter) {
        this.stepCounter = stepCounter;
    }

    PipelineSteps<T> fork() {
        return new PipelineSteps<>(stepCounter);
    }

    boolean isEmpty() {
        return nodes.isEmpty();
    }

    String defaultStepName() {
        return "step-" + (stepCounter[0] + 1);
    }

    void add(String name, PipelineRuntime.Node<T> node) {
        stepNames.add(requireNotBlank(name, "Step name"));
        stepCounter[0]++;
        nodes.add(node);
    }

    void addParallel(List<PipelineSteps<T>> branches) {
        for (PipelineSteps<T> branch : branches) {
            stepNames.addAll(branch.stepNames);
            requiredContexts.addAll(branch.requiredContexts);
            hasBatchCommit |= branch.hasBatchCommit;
        }
        nodes.add(PipelineStepNodes.parallel(branches));
    }

    void requireContext(Class<?> type) {
        requiredContexts.add(Objects.requireNonNull(type, "type"));
    }

    void addLocalContext(ClaimContextRegistration<?> registration) {
        localContexts.add(Objects.requireNonNull(registration, "registration"));
    }

    void setDefaultStepConcurrency(int maxConcurrency) {
        defaultStepConcurrency = requirePositiveConcurrency(maxConcurrency);
    }

    void markBatchCommit() {
        hasBatchCommit = true;
    }

    List<String> stepNames() {
        return List.copyOf(stepNames);
    }

    List<PipelineRuntime.Node<T>> nodes() {
        return List.copyOf(nodes);
    }

    List<PipelineRuntime.Node<T>> branchNodes() {
        return nodes;
    }

    Set<Class<?>> requiredContexts() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(requiredContexts));
    }

    int defaultStepConcurrency() {
        return defaultStepConcurrency;
    }

    Pipeline<T> build() {
        if (nodes.isEmpty()) {
            throw new IllegalStateException("Pipeline must have at least one step");
        }
        Map<Class<?>, String> bound = new HashMap<>();
        for (ClaimContextRegistration<?> reg : localContexts) {
            for (Class<?> type : reg.types()) {
                String existing = bound.putIfAbsent(type, reg.name());
                if (existing != null) {
                    throw new IllegalStateException(
                        "Duplicate pipeline ClaimContext binding for " + type.getName()
                            + " (registered by '" + existing + "' and '" + reg.name() + "')");
                }
            }
        }
        List<ClaimContextRegistration<?>> contexts = new ArrayList<>(localContexts);
        if (hasBatchCommit) {
            contexts.add(ClaimContextRegistration.of(
                PipelineRuntime.BatchCommits.class, (_, _) -> new PipelineRuntime.BatchCommits()));
        }
        return new Pipeline<>(this, contexts);
    }

    static String requireNotBlank(String name, String what) {
        if (Objects.requireNonNull(name, what).isBlank()) {
            throw new IllegalArgumentException(what + " must not be blank");
        }
        return name;
    }

    static int requirePositiveConcurrency(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be >= 1, got " + maxConcurrency);
        }
        return maxConcurrency;
    }
}
