package io.github.khopland.varde.bench;

import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** The benchmark's command line: {@link #parseArgs} and the value formats it accepts. */
final class BenchArgs {

    /** Load-mix flags that {@link SustainedBenchmark.Options#from} and {@link Claiming#from} read from the arguments. */
    private static final Pattern LOAD_MIX_FLAGS = Pattern.compile(
        "--(singular-share|singular-keys|retry-share|dead-letter-share|listen|keep-succeeded-days|batch-size|concurrency|handler|handler-ms|old-transaction)=");

    private BenchArgs() {}

    /**
     * Parses the command line, after putting the {@code --scenario} preset's arguments in front so any argument
     * given overrides them (see {@link Scenarios}). Besides the matrix flags:
     *
     * <ul>
     *   <li>{@code --scenario=<name>}: a preset ({@code matrix}, {@code cost}, {@code smoke}, {@code sustained},
     *       {@code soak-1h}, {@code soak-24h}, {@code backlog}, {@code backlog-10m})</li>
     *   <li>{@code --out=<dir>}: write a result bundle there (see {@link Bundle})</li>
     *   <li>{@code --role=all|producer|worker} and {@code --run-id=<id>}: split a load run over several JVMs</li>
     *   <li>{@code --warmup=<duration>}: push at the rate this long before measuring</li>
     *   <li>{@code --seed-ready=<n>}: push n ready tasks before any worker starts ({@code 10m}, {@code 500k} work)</li>
     *   <li>{@code --sample-interval=<duration>}: time-series resolution (default 10 s)</li>
     *   <li>{@code --fingerprint=<key>=<value>}: add a fact to the fingerprint (repeatable)</li>
     *   <li>{@code --sweep-keys=<n,...>} and {@code --sweep-active=<n,...>}: the cells of {@code singular-sweep}</li>
     *   <li>{@code --phases=<name,...>}: the phases of {@code workflow} to run (all)</li>
     *   <li>{@code --singular-share=<0..1>} (0.3), {@code --singular-keys=<n>} (1000), {@code --retry-share=<0..1>} (0.02),
     *       {@code --dead-letter-share} (0) and {@code --listen=false}: the load mix, and whether workers hold a
     *       {@code LISTEN} connection</li>
     *   <li>{@code --keep-succeeded-days=<n>} (0): record succeeded tasks in {@code task_outcome} and keep them n days</li>
     *   <li>{@code --batch-size=<n>} (16) and {@code --concurrency=<n>} (64, or the batch size if that is larger): the
     *       most tasks one claim fetches, and the most one node runs at once, in load and {@code cost} runs</li>
     *   <li>{@code --handler=task|batch} (task): run the topics with a {@code TaskHandler} or a {@code BatchHandler}
     *       (one call per claimed batch; {@code --concurrency} then counts batches), in load and {@code cost} runs</li>
     *   <li>{@code --handler-ms=<n>} (0): load-run handlers sleep this long, standing in for I/O; a batch handler sleeps
     *       once per batch</li>
     *   <li>{@code --old-transaction=<duration>} (0): hold a transaction open that long, from a fifth into a load run on,
     *       so that vacuum can't clean up meanwhile</li>
     *   <li>{@code --ramp-step=<n>}, {@code --ramp-every=<duration>} (5m) and {@code --ramp-max-p99=<ms>} (1000): step
     *       the rate up from {@code --rate} until it stops being healthy, and report the knee</li>
     *   <li>{@code --max-load=<x>}: refuse to start above this load average per CPU</li>
     *   <li>{@code --drop-after}: drop the {@code varde} and {@code varde_bench} schemas when done</li>
     *   <li>{@code --allow-any-database}: allow a database whose name doesn't contain {@code bench}</li>
     * </ul>
     */

    static VardeBenchmark.Config parseArgs(String[] rawArgs) {
        List<String> args = Scenarios.expand(Arrays.asList(rawArgs));
        int tasks = 5_000;
        int latencySamples = 60;
        int nodes = 1;
        String jdbcUrl = null;
        String user = null;
        String password = null;
        Path jsonOut = null;
        Duration duration = null;
        int rate = 1_000;
        Integer prepareThreshold = null;
        double simulatedRttMs = 0.0;
        String scenario = null;
        Path outDir = null;
        SustainedBenchmark.Role role = SustainedBenchmark.Role.ALL;
        String runId = null;
        Duration warmup = Duration.ZERO;
        long seedReady = 0;
        Duration sampleInterval = Duration.ofSeconds(10);
        Map<String, String> fingerprint = new TreeMap<>();
        boolean dropAfter = false;
        double maxLoad = -1;
        boolean allowAnyDatabase = false;

        for (String arg : args) {
            if (arg.startsWith("--tasks=")) {
                tasks = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--latency-samples=")) {
                latencySamples = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--nodes=")) {
                nodes = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--jdbc-url=")) {
                jdbcUrl = value(arg);
            } else if (arg.startsWith("--user=")) {
                user = value(arg);
            } else if (arg.startsWith("--password=")) {
                password = value(arg);
            } else if (arg.startsWith("--json-out=")) {
                jsonOut = Path.of(value(arg));
            } else if (arg.startsWith("--duration=")) {
                duration = parseDuration(value(arg));
            } else if (arg.startsWith("--rate=")) {
                rate = parseRate(value(arg));
            } else if (arg.startsWith("--prepare-threshold=")) {
                prepareThreshold = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--simulated-rtt-ms=")) {
                simulatedRttMs = Double.parseDouble(value(arg));
            } else if (arg.startsWith("--scenario=")) {
                scenario = value(arg);
            } else if (arg.startsWith("--out=")) {
                outDir = Path.of(value(arg));
            } else if (arg.startsWith("--role=")) {
                role = SustainedBenchmark.Role.valueOf(value(arg).toUpperCase(Locale.ROOT));
            } else if (arg.startsWith("--run-id=")) {
                runId = value(arg);
            } else if (arg.startsWith("--warmup=")) {
                String w = value(arg).trim();
                warmup = w.equals("0") ? Duration.ZERO : parseDuration(w);
            } else if (arg.startsWith("--seed-ready=")) {
                seedReady = parseCount(value(arg));
            } else if (arg.startsWith("--sample-interval=")) {
                sampleInterval = parseDuration(value(arg));
            } else if (arg.startsWith("--fingerprint=")) {
                String kv = value(arg);
                int eq = kv.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("--fingerprint takes key=value: " + arg);
                }
                fingerprint.put(kv.substring(0, eq).trim().toLowerCase(Locale.ROOT), kv.substring(eq + 1).trim());
            } else if (arg.equals("--drop-after")) {
                dropAfter = true;
            } else if (arg.startsWith("--max-load=")) {
                maxLoad = Double.parseDouble(value(arg));
            } else if (arg.equals("--allow-any-database")) {
                allowAnyDatabase = true;
            } else if (!arg.startsWith("--phases=") && !arg.startsWith("--sweep-keys=") && !arg.startsWith("--sweep-active=")
                && !arg.startsWith("--ramp-") && !LOAD_MIX_FLAGS.matcher(arg).lookingAt()) {
                // Read from VardeBenchmark.Config.args() by WorkflowScenario, SweepScenario, SustainedBenchmark.Ramp and SustainedBenchmark.Options.from
                throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }
        String resolvedScenario = scenario != null ? scenario : duration != null ? "sustained" : "matrix";
        Scenarios.kind(resolvedScenario);
        String resolvedRunId = runId != null ? runId
            : resolvedScenario + "-" + java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss", Locale.ROOT)
                .withZone(java.time.ZoneOffset.UTC).format(java.time.Instant.now());
        if (role == SustainedBenchmark.Role.WORKER && runId == null) {
            throw new IllegalArgumentException("--role=worker needs the producer's --run-id");
        }
        return new VardeBenchmark.Config(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, prepareThreshold,
            simulatedRttMs, resolvedScenario, outDir, role, resolvedRunId, warmup, seedReady, sampleInterval, fingerprint,
            // The preset's flags too: scenarios read --ramp-*, --sweep-* and the load mix from here
            dropAfter, maxLoad, allowAnyDatabase, args.stream().map(BenchArgs::redact).toList());
    }

    static String value(String arg) {
        return arg.substring(arg.indexOf('=') + 1);
    }

    private static String redact(String arg) {
        return arg.startsWith("--password=") ? "--password=***" : arg;
    }

    /** {@code 1000}, {@code 500k} or {@code 10m} (millions). */
    static long parseCount(String text) {
        String t = text.trim().toLowerCase(Locale.ROOT).replace("_", "");
        long multiplier = 1;
        if (t.endsWith("k")) {
            multiplier = 1_000;
            t = t.substring(0, t.length() - 1);
        } else if (t.endsWith("m")) {
            multiplier = 1_000_000;
            t = t.substring(0, t.length() - 1);
        }
        try {
            long n = Long.parseLong(t) * multiplier;
            if (n < 0) {
                throw new IllegalArgumentException("count must not be negative: " + text);
            }
            return n;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a count: " + text, e);
        }
    }

    /**
     * {@code 90s}, {@code 10m}, {@code 1h}, {@code 500ms}, or ISO-8601 ({@code PT1H}).
     *
     * @throws IllegalArgumentException if the text is blank, malformed, or not a positive duration
     */
    static Duration parseDuration(String text) {
        String t = text.trim().toLowerCase(Locale.ROOT);
        if (t.isEmpty()) {
            throw new IllegalArgumentException("--duration must not be empty (e.g. 90s, 10m, 1h, 500ms or PT1H)");
        }
        Duration duration;
        try {
            if (t.startsWith("pt")) {
                duration = Duration.parse(t);
            } else if (t.endsWith("ms")) {
                duration = Duration.ofMillis(Long.parseLong(t.substring(0, t.length() - 2)));
            } else {
                long value = Long.parseLong(t.substring(0, t.length() - 1));
                duration = switch (t.charAt(t.length() - 1)) {
                    case 's' -> Duration.ofSeconds(value);
                    case 'm' -> Duration.ofMinutes(value);
                    case 'h' -> Duration.ofHours(value);
                    default -> throw new IllegalArgumentException("Unsupported duration: " + text);
                };
            }
        } catch (NumberFormatException | DateTimeParseException | ArithmeticException e) {
            throw new IllegalArgumentException("Unsupported duration: " + text, e);
        }
        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("--duration must be positive: " + text);
        }
        return duration;
    }

    static int parseRate(String text) {
        int rate;
        try {
            rate = Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--rate must be a whole number of tasks per second: " + text, e);
        }
        if (rate < 0) {
            throw new IllegalArgumentException("--rate must not be negative: " + text);
        }
        return rate;
    }
}
