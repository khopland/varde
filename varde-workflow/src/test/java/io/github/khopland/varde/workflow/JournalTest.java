package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.workflow.Journal.Chunk;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class JournalTest {

    private static final Instant NOW = Instant.parse("2026-12-22T10:00:00.123Z");

    private static Entry step(String path, String value) {
        return new Entry(path, EventKind.STEP, StepStatus.OK, NOW, Stored.text(value));
    }

    @Test
    void entriesSurviveEncodingWithAllTheirParts() {
        List<Entry> entries = List.of(
            new Entry("charge", EventKind.STEP, StepStatus.OK, NOW, 1234, "a name", new Stored("java.lang.String", "json",
                "\"x\"".getBytes(StandardCharsets.UTF_8), null), "ref"),
            new Entry("charge\nkey", EventKind.TRANSACT, StepStatus.SKIPPED, NOW.minusSeconds(5), null),
            new Entry("items[0]/🙂a", EventKind.CHILD_DONE, StepStatus.FAILED, NOW.plusMillis(1), 0, null,
                new Stored(null, "application/x-custom", new byte[] {0, -1, 127}, null), null),
            new Entry("items[0]/🙃a", EventKind.STATE, StepStatus.TIMED_OUT, Instant.EPOCH, new Stored(null, "bin", new byte[300], null)));

        List<Entry> read = Journal.decode(Journal.encode(entries));

        assertThat(read).usingRecursiveComparison().isEqualTo(entries);
        assertThat(EventKind.values()).hasSizeLessThanOrEqualTo(16);
        assertThat(StepStatus.values()).hasSizeLessThanOrEqualTo(16);
    }

    @Test
    void largeChunksAreCompressed() {
        List<Entry> entries = List.of(step("a", "text ".repeat(1_000)));
        byte[] chunk = Journal.encode(entries);
        assertThat(chunk).hasSizeLessThan(200);
        assertThat(Journal.decode(chunk)).usingRecursiveComparison().isEqualTo(entries);
        assertThatThrownBy(() -> Journal.decode(Arrays.copyOf(chunk, chunk.length - 9))).isInstanceOf(RuntimeException.class);
    }

    @Test
    void anUnknownFormatIsNotRead() {
        byte[] chunk = Journal.encode(List.of(step("a", "x")));
        chunk[0] = 9;
        assertThatThrownBy(() -> Journal.decode(chunk)).isInstanceOf(CheckpointException.class).hasMessageContaining("format 9");
    }

    /** Applies the chunks as update_runs.sql does, with entries of random sizes that replace older ones now and then. */
    @Test
    void theRowAlwaysHoldsWhatTheJournalHas() {
        for (int seed = 0; seed < 50; seed++) {
            Random random = new Random(seed);
            List<byte[]> parts = new ArrayList<>(List.of(new byte[0]));
            Journal journal = Journal.read(parts);
            for (int save = 0; save < 60; save++) {
                for (int i = random.nextInt(3); i >= 0; i--) {
                    journal.add(step("s" + random.nextInt(80), text(random, random.nextInt(random.nextInt(10) == 0 ? 3000 : 60))));
                }
                Chunk chunk = journal.unsaved();
                Integer at = chunk.at();
                byte[] row = parts.removeLast();
                if (at != null) {
                    parts.subList(at, parts.size()).clear();
                    parts.add(chunk.bytes());
                }
                parts.add(at == null ? concat(chunk.bytes(), row) : new byte[0]);
                journal.saved(chunk);
                assertThat(journal.unsaved().unsaved()).isZero();
                assertThat(parts).hasSizeLessThanOrEqualTo(Journal.PARTS + 1);
                assertThat(parts.getLast()).hasSizeLessThanOrEqualTo(1_200);
                Journal read = Journal.read(parts);
                assertThat(shown(read)).as("seed %d, save %d", seed, save).isEqualTo(shown(journal));
                journal = random.nextBoolean() ? read : journal;
            }
        }
    }

    /** What a run adds after an update has begun belongs to the next one. */
    @Test
    void savingKeepsWhatCameMeanwhile() {
        Journal journal = Journal.read(List.of(new byte[0]));
        journal.add(step("a", "1"));
        Chunk chunk = journal.unsaved();
        journal.add(step("b", "2"));
        journal.saved(chunk);
        assertThat(Journal.decode(journal.unsaved().bytes())).extracting(Entry::path).containsExactly("b");
    }

    @Test
    void aSignalIsTakenOnceAndKnownByItsKey() {
        Journal journal = Journal.read(List.of(new byte[0]));
        Entry signal = new Entry(Journal.signalPath(7), EventKind.SIGNAL, StepStatus.OK, NOW, 0, "Go", null, "key");
        journal.add(signal);
        assertThat(journal.openSignals()).containsExactly(signal);
        assertThat(journal.hasReceived("Go", "key")).isTrue();
        assertThat(journal.hasReceived("Stop", "key")).isFalse();
        assertThat(journal.take(signal)).isTrue();
        assertThat(journal.take(signal)).isFalse();
        assertThat(journal.openSignals()).isEmpty();
    }

    /** Text that does not compress well, so that the parts fill up. */
    private static String text(Random random, int length) {
        return random.ints(length, ' ', '~').collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
            .toString();
    }

    private static List<String> shown(Journal journal) {
        return journal.entries().stream().map(e -> e.path() + "=" + e.text()).toList();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        return ByteBuffer.allocate(a.length + b.length).put(a).put(b).array();
    }
}
