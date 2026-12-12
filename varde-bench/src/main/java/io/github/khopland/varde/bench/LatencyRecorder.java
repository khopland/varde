package io.github.khopland.varde.bench;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Base64;
import java.util.zip.DataFormatException;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Push-to-start latency, in microseconds, measured from each task's <em>intended</em> push time.
 *
 * <p>The producer stamps every payload with the time the task was due under the fixed rate, not the time it
 * got around to pushing it. If the producer stalls, the tasks it pushes late still carry their due times, so
 * the stall shows in the latency instead of hiding (coordinated omission). Times are wall-clock nanoseconds
 * since the epoch, so producer and worker pods on one machine share a clock without any sync.
 *
 * <p>{@link #interval()} returns what was recorded since the last call (for the time series), while
 * {@link #total()} keeps everything since {@link #reset()}. Histograms auto-resize, so there is no ceiling.
 */
final class LatencyRecorder {

    private static final int DIGITS = 3;

    private final Recorder recorder = new Recorder(DIGITS);
    private final Histogram total = new Histogram(DIGITS);
    private volatile boolean enabled = true;

    /** Wall-clock nanoseconds since the epoch. */
    static long epochNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    void recordSince(long intendedEpochNanos) {
        if (enabled) {
            recorder.recordValue(Math.max(0L, (epochNanos() - intendedEpochNanos) / 1_000L));
        }
    }

    /** Stops or resumes recording, for example during warmup. */
    void enabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Clears everything recorded so far. */
    synchronized void reset() {
        recorder.reset();
        total.reset();
    }

    /** Values recorded since the previous call; they are also added to {@link #total()}. */
    synchronized Histogram interval() {
        Histogram h = recorder.getIntervalHistogram();
        total.add(h);
        return h;
    }

    /** Everything recorded since the last {@link #reset()}, including what no {@link #interval()} took yet. */
    synchronized Histogram total() {
        interval();
        return total.copy();
    }

    static double ms(Histogram h, double percentile) {
        return h.getTotalCount() == 0 ? 0.0 : h.getValueAtPercentile(percentile) / 1_000.0;
    }

    static double maxMs(Histogram h) {
        return h.getTotalCount() == 0 ? 0.0 : h.getMaxValue() / 1_000.0;
    }

    /** Compressed, base64: what a bundle stores so pods' histograms can be merged later. */
    static String encode(Histogram h) {
        ByteBuffer buffer = ByteBuffer.allocate(h.getNeededByteBufferCapacity());
        int length = h.encodeIntoCompressedByteBuffer(buffer);
        byte[] bytes = new byte[length];
        buffer.flip();
        buffer.get(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    static Histogram decode(String encoded) {
        try {
            return Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(Base64.getDecoder().decode(encoded)), 0);
        } catch (DataFormatException e) {
            throw new IllegalArgumentException("Not an encoded histogram", e);
        }
    }
}
