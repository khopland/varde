package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * A run's input and journal as text, to check in a test that new code still fits runs that are in production: take one
 * with {@link WorkflowAdmin#snapshot} or from the dashboard, keep it with the tests, and give it to
 * {@link WorkflowTester#replay} or {@link WorkflowRunner#replay}.
 */
@Experimental
public final class RunSnapshot {

    private static final String FORMAT = "varde-run-snapshot 1";
    private static final String INPUT = "/input";
    private static final String JOURNAL = "journal";

    private final UUID runId;
    private final String workflowName;
    private final String businessKey;
    private final RunStatus status;
    private final int generation;
    private final int workflowVersion;
    private final Stored input;
    private final Map<String, String> headers;
    private final List<Entry> entries;

    private RunSnapshot(UUID runId, String workflowName, String businessKey, RunStatus status, int generation,
                        int workflowVersion, Stored input, Map<String, String> headers, List<Entry> entries) {
        this.runId = runId;
        this.workflowName = workflowName;
        this.businessKey = businessKey;
        this.status = status;
        this.generation = generation;
        this.workflowVersion = workflowVersion;
        this.input = input;
        this.headers = Map.copyOf(headers);
        this.entries = List.copyOf(entries);
    }

    static RunSnapshot of(RunRow run) {
        return new RunSnapshot(run.id, run.workflow, run.key, run.status, run.generation, run.version, run.input,
            run.headers, run.journal().entries());
    }

    /** The run as it was, with a journal of its own. */
    RunRow row() {
        RunRow row = new RunRow(runId, workflowName, businessKey, null, null, workflowVersion, null, input);
        row.headers = headers;
        row.generation = generation;
        row.status = status;
        row.replaceJournal(Journal.of(entries));
        return row;
    }

    public UUID runId() {
        return runId;
    }

    public String workflowName() {
        return workflowName;
    }

    public String businessKey() {
        return businessKey;
    }

    public RunStatus status() {
        return status;
    }

    public int generation() {
        return generation;
    }

    public int workflowVersion() {
        return workflowVersion;
    }

    /** The snapshot as text, which {@link #parse} reads back. Its journal is in the format the database has. */
    public String text() {
        List<Entry> all = new ArrayList<>();
        all.add(new Entry(INPUT, EventKind.STEP, StepStatus.OK, Instant.EPOCH, input));
        all.addAll(entries);
        return FORMAT + "\n"
            + "workflow " + URLEncoder.encode(workflowName, StandardCharsets.UTF_8) + "\n"
            + "key " + URLEncoder.encode(businessKey, StandardCharsets.UTF_8) + "\n"
            + "run " + runId + "\n"
            + "status " + status.name() + "\n"
            + "generation " + generation + "\n"
            + "version " + workflowVersion + "\n"
            + (headers.isEmpty() ? "" : "headers " + URLEncoder.encode(ExtensionJdbc.headersJson(headers), StandardCharsets.UTF_8) + "\n")
            + JOURNAL + "\n"
            + Base64.getMimeEncoder(76, new byte[] {'\n'}).encodeToString(Journal.encode(all)) + "\n";
    }

    /** Reads what {@link #text} wrote. */
    public static RunSnapshot parse(String text) {
        Objects.requireNonNull(text, "text");
        String[] lines = text.strip().split("\r?\n", -1);
        if (lines.length == 0 || !lines[0].strip().equals(FORMAT)) {
            throw new IllegalArgumentException("Not a run snapshot: it must begin with '" + FORMAT + "'");
        }
        Map<String, String> fields = new HashMap<>();
        StringBuilder journal = new StringBuilder();
        boolean inJournal = false;
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i].strip();
            if (inJournal) {
                journal.append(line);
            } else if (line.equals(JOURNAL)) {
                inJournal = true;
            } else if (!line.isEmpty()) {
                int space = line.indexOf(' ');
                fields.put(space < 0 ? line : line.substring(0, space), space < 0 ? "" : line.substring(space + 1));
            }
        }
        try {
            List<Entry> all = new ArrayList<>(Journal.decode(Base64.getMimeDecoder().decode(journal.toString())));
            Entry input = all.isEmpty() ? null : all.removeFirst();
            if (input == null || !input.path().equals(INPUT) || input.value() == null) {
                throw new IllegalArgumentException("The run snapshot has no input");
            }
            return new RunSnapshot(UUID.fromString(field(fields, "run")),
                URLDecoder.decode(field(fields, "workflow"), StandardCharsets.UTF_8),
                URLDecoder.decode(field(fields, "key"), StandardCharsets.UTF_8), RunStatus.valueOf(field(fields, "status")),
                Integer.parseInt(field(fields, "generation")), Integer.parseInt(field(fields, "version")), input.value(),
                ExtensionJdbc.headers(URLDecoder.decode(fields.getOrDefault("headers", ""), StandardCharsets.UTF_8)), all);
        } catch (CheckpointException | IndexOutOfBoundsException e) {
            throw new IllegalArgumentException("The journal of the run snapshot is damaged", e);
        }
    }

    private static String field(Map<String, String> fields, String name) {
        String value = fields.get(name);
        if (value == null) {
            throw new IllegalArgumentException("The run snapshot has no '" + name + "'");
        }
        return value;
    }

    @Override
    public String toString() {
        return "RunSnapshot[" + workflowName + " '" + businessKey + "' " + runId + ", " + status + "]";
    }
}
