package io.github.khopland.varde.bench;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * The directory one run writes its results to ({@code --out=<dir>}):
 *
 * <ul>
 *   <li>{@code meta.json}: run id, scenario, role, arguments, git commit, which {@code varde-core} ran, times</li>
 *   <li>{@code fingerprint.json}: the {@link Fingerprint}</li>
 *   <li>{@code summary.json}: the scenario's result</li>
 *   <li>{@code series.jsonl}: one line per sample (load runs)</li>
 *   <li>{@code statements.jsonl}: the top statements every few minutes (load runs)</li>
 * </ul>
 *
 * <p>Without {@code --out}, nothing is written and the methods do nothing.
 */
final class Bundle {

    record Meta(
        String runId,
        String scenario,
        String role,
        List<String> args,
        @Nullable String gitCommit,
        String vardeCore,
        Instant startedAt,
        @Nullable Instant endedAt
    ) {}

    private final @Nullable Path dir;
    private Meta meta;

    private Bundle(@Nullable Path dir, Meta meta) {
        this.dir = dir;
        this.meta = meta;
    }

    static Bundle open(@Nullable Path dir, String runId, String scenario, String role, List<String> args) {
        if (dir != null) {
            try {
                Files.createDirectories(dir);
                if (Files.exists(dir.resolve("summary.json"))) {
                    throw new IllegalStateException("Bundle directory already holds a run: " + dir.toAbsolutePath());
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Could not create " + dir, e);
            }
        }
        Bundle bundle = new Bundle(dir, new Meta(runId, scenario, role, List.copyOf(args), gitCommit(), vardeCoreJar(),
            Instant.now(), null));
        bundle.writeMeta();
        return bundle;
    }

    boolean enabled() {
        return dir != null;
    }

    @Nullable Path dir() {
        return dir;
    }

    void fingerprint(Fingerprint fingerprint) {
        if (dir != null) {
            BenchJson.write(dir.resolve("fingerprint.json"), fingerprint);
        }
    }

    void summary(Object summary) {
        if (dir != null) {
            BenchJson.write(dir.resolve("summary.json"), summary);
        }
        meta = new Meta(meta.runId(), meta.scenario(), meta.role(), meta.args(), meta.gitCommit(), meta.vardeCore(),
            meta.startedAt(), Instant.now());
        writeMeta();
    }

    void series(Object sample) {
        if (dir != null) {
            BenchJson.appendLine(dir.resolve("series.jsonl"), sample);
        }
    }

    void statements(Object snapshot) {
        if (dir != null) {
            BenchJson.appendLine(dir.resolve("statements.jsonl"), snapshot);
        }
    }

    private void writeMeta() {
        if (dir != null) {
            BenchJson.write(dir.resolve("meta.json"), meta);
        }
    }

    /** {@code VARDE_BENCH_GIT_COMMIT}, then {@code GITHUB_SHA}, then {@code git rev-parse HEAD} if git is there. */
    static @Nullable String gitCommit() {
        for (String name : List.of("VARDE_BENCH_GIT_COMMIT", "GITHUB_SHA")) {
            String value = System.getenv(name);
            if (value != null && !value.isBlank()) {
                return value.trim();
            }
        }
        try {
            Process p = new ProcessBuilder("git", "rev-parse", "HEAD").redirectErrorStream(true).start();
            if (!p.waitFor(5, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return null;
            }
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            return p.exitValue() == 0 && out.matches("[0-9a-f]{40}") ? out : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * Where {@code varde-core} was loaded from: the jar name, or the classes directory. An A/B run swaps this jar,
     * so each bundle records which engine it measured.
     */
    static String vardeCoreJar() {
        var source = Varde.class.getProtectionDomain().getCodeSource();
        if (source == null || source.getLocation() == null) {
            return "unknown";
        }
        String path = source.getLocation().getPath();
        String version = System.getenv("VARDE_BENCH_CORE_LABEL");
        return version != null && !version.isBlank() ? version + " (" + path + ")" : path;
    }
}
