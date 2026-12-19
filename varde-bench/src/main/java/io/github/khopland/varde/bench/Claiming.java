package io.github.khopland.varde.bench;

import java.util.List;

/**
 * How workers claim and handle in load and {@code cost} runs: {@code --batch-size} (16), {@code --concurrency} and
 * {@code --handler=task|batch} (task). With {@code task} the topics get a {@code TaskHandler}, and concurrency is how
 * many tasks a node runs at once (64, or the batch size if that is larger, since a claim never fetches more). With
 * {@code batch} they get a {@code BatchHandler}, as a {@code BatchTopicHandler} would: one call per claimed batch,
 * and concurrency is how many batches run at once, by default enough for the same tasks in flight as {@code task}
 * (4 batches of 16, or 1 of 100).
 */
record Claiming(int batchSize, int concurrency, boolean batchHandler) {

    static final Claiming DEFAULT = new Claiming(16, 64);

    Claiming {
        if (batchSize < 1 || concurrency < 1 || (!batchHandler && concurrency < batchSize)) {
            throw new IllegalArgumentException("--batch-size must be at least 1 and at most --concurrency: "
                + batchSize + " > " + concurrency);
        }
    }

    Claiming(int batchSize, int concurrency) {
        this(batchSize, concurrency, false);
    }

    static Claiming from(List<String> args) {
        Integer batch = null;
        Integer concurrency = null;
        boolean batchHandler = false;
        for (String arg : args) {
            if (arg.startsWith("--batch-size=")) {
                batch = Integer.parseInt(BenchArgs.value(arg));
            } else if (arg.startsWith("--concurrency=")) {
                concurrency = Integer.parseInt(BenchArgs.value(arg));
            } else if (arg.startsWith("--handler=")) {
                batchHandler = switch (BenchArgs.value(arg)) {
                    case "task" -> false;
                    case "batch" -> true;
                    default -> throw new IllegalArgumentException("--handler must be task or batch: " + BenchArgs.value(arg));
                };
            }
        }
        int b = batch == null ? DEFAULT.batchSize() : batch;
        if (concurrency != null) {
            return new Claiming(b, concurrency, batchHandler);
        }
        int tasks = Math.max(DEFAULT.concurrency(), b);
        return new Claiming(b, batchHandler ? Math.ceilDiv(tasks, Math.max(1, b)) : tasks, batchHandler);
    }
}
