package io.github.khopland.varde.flow;

/**
 * Replay of a run found that the workflow code no longer matches the run's journal: a step was renamed, reordered,
 * removed or changed kind since it was recorded. The run becomes {@link RunStatus#STUCK} with its journal kept, and
 * its driver task is dead-lettered: deploy code that matches (or versions the change) and revive the dead letter to
 * resume the run.
 */
public class NonDeterminismException extends CheckpointException {

    public NonDeterminismException(String message) {
        super(message);
    }
}
