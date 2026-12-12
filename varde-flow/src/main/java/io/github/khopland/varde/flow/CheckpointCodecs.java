package io.github.khopland.varde.flow;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;

/**
 * Chooses the {@link PayloadCodecs} that store a task's checkpoint values. The default uses the engine's codecs
 * (everything registered with {@code Varde.Builder#codecs}). Return different codecs per task to, for example,
 * encrypt checkpoints under the task's data subject:
 *
 * <pre>{@code
 * VardeFlows.builder()
 *     .checkpointCodecs((task, engineCodecs) -> crypto.sealingCodecs(
 *         VardeCrypto.decrypted(task).subjectId(), "flow_checkpoint:" + task.id()))
 *     .build();
 * }</pre>
 *
 * <p>Called at most once per handler execution, the first time the handler reads or writes a checkpoint value.
 */
@FunctionalInterface
public interface CheckpointCodecs {

    /** The engine's codecs, unchanged. */
    CheckpointCodecs ENGINE = (task, engineCodecs) -> engineCodecs;

    PayloadCodecs codecsFor(Task<?> task, PayloadCodecs engineCodecs);
}
