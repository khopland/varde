package io.github.khopland.varde.bench;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Facts about where a run happened: the machine the harness ran on, the JVM, and the Postgres server and its
 * non-default settings. Results are only compared between runs with the same {@link #key()}.
 *
 * <p>The harness can't see the database host's disk or {@code pg_test_fsync} from a client, so those come in
 * as extras: {@code --fingerprint=disk=KINGSTON SNV3S1000G} on the command line, or environment variables
 * {@code VARDE_BENCH_FP_<NAME>} (for example {@code VARDE_BENCH_FP_ENVIRONMENT=kveldstad}).
 *
 * @param environment where the run happened, from the {@code environment} extra (for example {@code github},
 *     {@code kveldstad} or {@code local})
 * @param cpuModel the CPU model this JVM sees, from {@code /proc/cpuinfo} or {@code sysctl}
 * @param cpus the processors available to this JVM (after container limits)
 * @param memoryBytes total physical memory this JVM sees
 * @param os operating system name, version and architecture
 * @param kernel the Linux kernel version line, when there is one
 * @param java the JVM vendor and version
 * @param jvmArgs the JVM's input arguments
 * @param postgres the server version, or {@code null} without a database
 * @param postgresSettings every Postgres setting whose source is not the built-in default, as {@code SHOW} gives it
 * @param extras what {@code --fingerprint} and {@code VARDE_BENCH_FP_*} added
 */
record Fingerprint(
    String environment,
    String cpuModel,
    int cpus,
    long memoryBytes,
    String os,
    @Nullable String kernel,
    String java,
    List<String> jvmArgs,
    @Nullable String postgres,
    Map<String, String> postgresSettings,
    Map<String, String> extras
) {

    /**
     * What has to match for two runs to be comparable: environment, CPU, cores, memory, Postgres version and
     * settings that change performance. Postgres settings like {@code application_name} are left out.
     */
    String key() {
        StringBuilder sb = new StringBuilder();
        sb.append(environment).append('|').append(cpuModel).append('|').append(cpus).append('|')
            .append(memoryBytes / (1L << 30)).append("G|").append(postgres);
        for (String name : List.of("shared_buffers", "max_wal_size", "fsync", "synchronous_commit", "full_page_writes",
            "wal_compression", "checkpoint_timeout", "work_mem", "effective_io_concurrency", "random_page_cost")) {
            String value = postgresSettings.get(name);
            if (value != null) {
                sb.append('|').append(name).append('=').append(value);
            }
        }
        extras.entrySet().stream()
            .filter(e -> e.getKey().equals("disk") || e.getKey().equals("vcpus"))
            .forEach(e -> sb.append('|').append(e.getKey()).append('=').append(e.getValue()));
        return sb.toString();
    }

    static Fingerprint collect(@Nullable DataSource ds, Map<String, String> commandLineExtras) {
        Map<String, String> extras = new TreeMap<>();
        System.getenv().forEach((name, value) -> {
            if (name.startsWith("VARDE_BENCH_FP_") && name.length() > "VARDE_BENCH_FP_".length()) {
                extras.put(name.substring("VARDE_BENCH_FP_".length()).toLowerCase(Locale.ROOT), value);
            }
        });
        extras.putAll(commandLineExtras);
        String environment = extras.getOrDefault("environment", System.getenv("GITHUB_ACTIONS") != null ? "github" : "local");

        String postgres = null;
        Map<String, String> settings = new LinkedHashMap<>();
        if (ds != null) {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                try (ResultSet rs = st.executeQuery("/*bench*/ SELECT version()")) {
                    rs.next();
                    postgres = rs.getString(1);
                }
                // pg_settings.setting counts in pages for some settings, and current_setting() answers as SHOW does: 512MB
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT name, current_setting(name)
                    FROM pg_settings
                    WHERE source NOT IN ('default', 'override', 'client', 'session')
                       OR name IN ('shared_buffers', 'max_wal_size', 'fsync', 'synchronous_commit', 'full_page_writes',
                                   'checkpoint_timeout', 'shared_preload_libraries', 'max_connections')
                    ORDER BY name
                    """)) {
                    while (rs.next()) {
                        settings.put(rs.getString(1), rs.getString(2));
                    }
                }
            } catch (SQLException e) {
                extras.put("postgres_error", e.getMessage());
            }
        }

        var os = ManagementFactory.getOperatingSystemMXBean();
        long memory = os instanceof com.sun.management.OperatingSystemMXBean sun ? sun.getTotalMemorySize() : -1L;
        return new Fingerprint(
            environment,
            detectCpuModel(),
            Runtime.getRuntime().availableProcessors(),
            memory,
            System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch"),
            readFirstLine(Path.of("/proc/version")),
            System.getProperty("java.vendor") + " " + Runtime.version(),
            List.copyOf(ManagementFactory.getRuntimeMXBean().getInputArguments()),
            postgres,
            settings,
            extras);
    }

    private static String detectCpuModel() {
        Path cpuinfo = Path.of("/proc/cpuinfo");
        if (Files.isReadable(cpuinfo)) {
            try (Stream<String> lines = Files.lines(cpuinfo, StandardCharsets.UTF_8)) {
                return lines.filter(l -> l.startsWith("model name"))
                    .map(l -> l.substring(l.indexOf(':') + 1).trim())
                    .findFirst()
                    .orElse("unknown");
            } catch (IOException | java.io.UncheckedIOException e) {
                return "unknown";
            }
        }
        try {
            Process p = new ProcessBuilder("sysctl", "-n", "machdep.cpu.brand_string").redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            return p.waitFor() == 0 && !out.isEmpty() ? out : "unknown";
        } catch (IOException e) {
            return "unknown";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "unknown";
        }
    }

    private static @Nullable String readFirstLine(Path file) {
        if (!Files.isReadable(file)) {
            return null;
        }
        try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
            return lines.findFirst().orElse(null);
        } catch (IOException | java.io.UncheckedIOException e) {
            return null;
        }
    }
}
