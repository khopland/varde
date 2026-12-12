package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Internal AST nodes for {@link Pipeline} validation and execution. */
sealed interface PipelineNode<T> permits PipelineNode.Each, PipelineNode.Batch, PipelineNode.Sequence, PipelineNode.Fork {

    static <T> Each<T> each(Mode mode, EachStep<T> step) {
        StepContract contract = StepContract.ofEach(step);
        return new Each<>(0, mode, step, contract, contract.readable(), contract.provided(), contract.cacheable());
    }

    static <T> Batch<T> batch(BatchStep<T> step) {
        StepContract contract = StepContract.ofBatch(step);
        return new Batch<>(0, step, contract, contract.readable(), contract.provided(), contract.cacheable());
    }

    /** Copies the tree with every leaf numbered depth-first from 1, the order validation counts steps in. */
    static <T> List<PipelineNode<T>> renumber(List<PipelineNode<T>> nodes) {
        int[] counter = {0};
        return List.copyOf(renumber(nodes, counter));
    }

    private static <T> List<PipelineNode<T>> renumber(List<PipelineNode<T>> nodes, int[] counter) {
        List<PipelineNode<T>> out = new ArrayList<>(nodes.size());
        for (PipelineNode<T> node : nodes) {
            out.add(switch (node) {
                case Each<T> e -> new Each<>(++counter[0], e.mode(), e.step(), e.contract(), e.readable(), e.writable(), e.cacheable());
                case Batch<T> b -> new Batch<>(++counter[0], b.step(), b.contract(), b.readable(), b.writable(), b.cacheable());
                case Sequence<T> seq -> new Sequence<>(List.copyOf(renumber(seq.steps(), counter)));
                case Fork<T> fork -> new Fork<>(List.copyOf(renumber(fork.branches(), counter)));
            });
        }
        return out;
    }

    record Each<T>(
        int number,
        Mode mode,
        EachStep<T> step,
        StepContract contract,
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) implements PipelineNode<T> {}

    record Batch<T>(
        int number,
        BatchStep<T> step,
        StepContract contract,
        Set<SupplementKey<?>> readable,
        Set<SupplementKey<?>> writable,
        Set<SupplementKey<?>> cacheable
    ) implements PipelineNode<T> {}

    record Sequence<T>(List<PipelineNode<T>> steps) implements PipelineNode<T> {}

    record Fork<T>(List<PipelineNode<T>> branches) implements PipelineNode<T> {}
}
