package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Build-time DAG validator for {@link Pipeline} and {@link Pipeline.Fragment}. */
final class PipelineValidator {

    private PipelineValidator() {}

    record Summary(
        Set<SupplementKey<?>> openRequires,
        Set<SupplementKey<?>> allReads,
        Set<SupplementKey<?>> provided,
        Set<SupplementKey<?>> cached
    ) {}

    static <T> Summary validate(List<PipelineNode<T>> steps, boolean allowOpenRequires) {
        return validate(steps, Set.of(), allowOpenRequires);
    }

    static <T> Summary validate(
        List<PipelineNode<T>> steps,
        List<BatchContextRegistration<?>> contexts,
        boolean allowOpenRequires
    ) {
        List<String> violations = new ArrayList<>();
        Set<SupplementKey<?>> initialProvided = new LinkedHashSet<>();
        for (BatchContextRegistration<?> reg : contexts) {
            for (BatchKey<?> key : reg.keys()) {
                if (!initialProvided.add(key)) {
                    violations.add("BatchContextRegistration '" + reg.name() + "' binds duplicate key " + key);
                }
            }
        }
        int[] stepCounter = new int[] {0};
        Set<SupplementKey<?>> providedSoFar = new LinkedHashSet<>(initialProvided);
        Set<SupplementKey<?>> cachedSoFar = new LinkedHashSet<>();
        Summary summary = validateSequence(
            steps, providedSoFar, cachedSoFar, Set.of(), allowOpenRequires, stepCounter, violations);
        if (!violations.isEmpty()) {
            throw new PipelineValidationException(violations);
        }
        return summary;
    }

    static <T> Summary validate(
        List<PipelineNode<T>> steps,
        Set<SupplementKey<?>> initialProvided,
        boolean allowOpenRequires
    ) {
        List<String> violations = new ArrayList<>();
        int[] stepCounter = new int[] {0};
        Set<SupplementKey<?>> providedSoFar = new LinkedHashSet<>(initialProvided);
        Set<SupplementKey<?>> cachedSoFar = new LinkedHashSet<>();
        Summary summary = validateSequence(
            steps, providedSoFar, cachedSoFar, Set.of(), allowOpenRequires, stepCounter, violations);
        if (!violations.isEmpty()) {
            throw new PipelineValidationException(violations);
        }
        return summary;
    }

    private static <T> Summary validateSequence(
        List<PipelineNode<T>> nodes,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvidedByParent,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>();
        Set<SupplementKey<?>> seqProvided = new LinkedHashSet<>();
        Set<SupplementKey<?>> seqCached = new LinkedHashSet<>();

        for (int i = 0; i < nodes.size(); i++) {
            Set<SupplementKey<?>> laterProvided = new LinkedHashSet<>(laterProvidedByParent);
            for (int j = i + 1; j < nodes.size(); j++) {
                collectProvided(nodes.get(j), laterProvided);
            }
            Summary sub = validateNode(
                nodes.get(i), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            for (SupplementKey<?> req : sub.openRequires()) {
                if (!providedSoFar.contains(req) && !cachedSoFar.contains(req)) {
                    openRequires.add(req);
                }
            }
            allReads.addAll(sub.allReads());
            seqProvided.addAll(sub.provided());
            seqCached.addAll(sub.cached());
            providedSoFar.addAll(sub.provided());
            cachedSoFar.addAll(sub.cached());
        }
        return new Summary(openRequires, allReads, seqProvided, seqCached);
    }

    private static <T> Summary validateNode(
        PipelineNode<T> node,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        return switch (node) {
            case PipelineNode.Each<T> each -> validateLeaf(
                each.contract(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case PipelineNode.Batch<T> batch -> validateLeaf(
                batch.contract(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case PipelineNode.Sequence<T> sequence -> validateSequence(
                sequence.steps(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
            case PipelineNode.Fork<T> fork -> validateFork(
                fork.branches(), providedSoFar, cachedSoFar, laterProvided, allowOpenRequires, stepCounter, violations);
        };
    }

    private static Summary validateLeaf(
        StepContract contract,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        int stepNum = ++stepCounter[0];
        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>(contract.required());
        allReads.addAll(contract.cached());

        // Self-consistency checks on a single step
        for (SupplementKey<?> key : contract.provided()) {
            if (contract.cached().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key + " as both provided and cached");
            }
            if (contract.required().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key
                    + " as both required and provided (use caches() for read-or-compute)");
            }
        }
        for (SupplementKey<?> key : contract.required()) {
            if (contract.cached().contains(key)) {
                violations.add("Step #" + stepNum + " declares " + key
                    + " as both required and cached (use caches() alone)");
            }
        }

        // Check requirements against upstream availability
        for (SupplementKey<?> req : contract.required()) {
            boolean available = providedSoFar.contains(req) || cachedSoFar.contains(req);
            if (!available) {
                if (laterProvided.contains(req)) {
                    violations.add("Step #" + stepNum + " requires " + req
                        + ", which is provided later (reorder steps)");
                } else if (allowOpenRequires) {
                    openRequires.add(req);
                } else {
                    violations.add("Step #" + stepNum + " requires " + req
                        + ", but no earlier step provides it");
                }
            }
        }

        // Check duplicate providers
        for (SupplementKey<?> prov : contract.provided()) {
            if (providedSoFar.contains(prov) || cachedSoFar.contains(prov)) {
                violations.add("Step #" + stepNum + " provides " + prov
                    + ", which is already provided or cached by an earlier step");
            }
        }

        return new Summary(openRequires, allReads, contract.provided(), contract.cached());
    }

    private static <T> Summary validateFork(
        List<PipelineNode<T>> branches,
        Set<SupplementKey<?>> providedSoFar,
        Set<SupplementKey<?>> cachedSoFar,
        Set<SupplementKey<?>> laterProvided,
        boolean allowOpenRequires,
        int[] stepCounter,
        List<String> violations
    ) {
        // Compute all keys provided by sibling branches so we detect cross-branch read-write races
        // even when allowOpenRequires is true (and avoid false "missing" duplicates).
        List<Summary> summaries = new ArrayList<>(branches.size());
        for (int idx = 0; idx < branches.size(); idx++) {
            PipelineNode<T> branch = branches.get(idx);
            Set<SupplementKey<?>> branchProvided = new LinkedHashSet<>(providedSoFar);
            Set<SupplementKey<?>> branchCached = new LinkedHashSet<>(cachedSoFar);
            // Suppress "missing" for a key provided by a sibling branch; report it cleanly as a race below.
            Set<SupplementKey<?>> siblingProvided = new LinkedHashSet<>();
            for (int otherIdx = 0; otherIdx < branches.size(); otherIdx++) {
                if (otherIdx != idx) {
                    collectProvided(branches.get(otherIdx), siblingProvided);
                }
            }
            List<String> branchViolations = new ArrayList<>();
            Summary sub = validateNode(
                branch, branchProvided, branchCached, laterProvided,
                true, stepCounter, branchViolations);
            violations.addAll(branchViolations);

            // Any open requirement that isn't a sibling race is either an open fragment requirement
            // or a genuine missing provider at top-level.
            Set<SupplementKey<?>> realOpen = new LinkedHashSet<>();
            for (SupplementKey<?> req : sub.openRequires()) {
                if (siblingProvided.contains(req)) {
                    // Handled below as a crisp parallel read-write race message.
                    continue;
                }
                if (allowOpenRequires) {
                    realOpen.add(req);
                } else {
                    violations.add("A parallel branch requires " + req + ", but no earlier step provides it");
                }
            }
            summaries.add(new Summary(realOpen, sub.allReads(), sub.provided(), sub.cached()));
        }

        // Cross-branch conflict checks
        Set<SupplementKey<?>> reportedWriteWrite = new HashSet<>();
        Set<SupplementKey<?>> reportedProvideCache = new HashSet<>();
        Set<SupplementKey<?>> reportedReadWrite = new HashSet<>();
        for (int i = 0; i < summaries.size(); i++) {
            Summary left = summaries.get(i);
            for (int j = i + 1; j < summaries.size(); j++) {
                Summary right = summaries.get(j);
                for (SupplementKey<?> key : left.provided()) {
                    if (right.provided().contains(key) && reportedWriteWrite.add(key)) {
                        violations.add("Parallel branches both provide " + key + " (write-write conflict)");
                    }
                    if (right.cached().contains(key) && reportedProvideCache.add(key)) {
                        violations.add("Parallel branches conflict on " + key
                            + " (one branch provides it while another caches it)");
                    }
                    if (right.allReads().contains(key) && !right.cached().contains(key) && reportedReadWrite.add(key)) {
                        violations.add("Parallel branch provides " + key
                            + " while a sibling branch reads it (move provider before parallel())");
                    }
                }
                for (SupplementKey<?> key : right.provided()) {
                    if (left.cached().contains(key) && reportedProvideCache.add(key)) {
                        violations.add("Parallel branches conflict on " + key
                            + " (one branch provides it while another caches it)");
                    }
                    if (left.allReads().contains(key) && !left.cached().contains(key) && reportedReadWrite.add(key)) {
                        violations.add("Parallel branch provides " + key
                            + " while a sibling branch reads it (move provider before parallel())");
                    }
                }
            }
        }

        Set<SupplementKey<?>> openRequires = new LinkedHashSet<>();
        Set<SupplementKey<?>> allReads = new LinkedHashSet<>();
        Set<SupplementKey<?>> allProvided = new LinkedHashSet<>();
        Set<SupplementKey<?>> allCached = new LinkedHashSet<>();
        for (Summary sub : summaries) {
            openRequires.addAll(sub.openRequires());
            allReads.addAll(sub.allReads());
            allProvided.addAll(sub.provided());
            allCached.addAll(sub.cached());
        }
        return new Summary(openRequires, allReads, allProvided, allCached);
    }

    private static <T> void collectProvided(PipelineNode<T> node, Set<SupplementKey<?>> out) {
        switch (node) {
            case PipelineNode.Each<T> each -> out.addAll(each.contract().provided());
            case PipelineNode.Batch<T> batch -> out.addAll(batch.contract().provided());
            case PipelineNode.Sequence<T> seq -> {
                for (PipelineNode<T> child : seq.steps()) {
                    collectProvided(child, out);
                }
            }
            case PipelineNode.Fork<T> fork -> {
                for (PipelineNode<T> branch : fork.branches()) {
                    collectProvided(branch, out);
                }
            }
        }
    }
}
