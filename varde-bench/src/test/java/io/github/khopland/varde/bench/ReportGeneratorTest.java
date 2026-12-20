package io.github.khopland.varde.bench;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReportGeneratorTest {

    private static final String SHA = "9e42e9430e95633982df4a7eaefd9dbd459c8dc4";

    @Test
    void rendersLoadRampAndCostBundlesAsOneSelfContainedPage(@TempDir Path tmp) throws Exception {
        Path ramp = tmp.resolve("bench-ramp-9e42e94");
        Files.createDirectories(ramp);
        write(ramp, "meta.json", """
            {"scenario":"ramp","gitCommit":"%s","startedAt":"2026-12-18T13:34:00Z",
             "args":["--scenario=ramp","--password=secret","--rate=250"]}""".formatted(SHA));
        write(ramp, "fingerprint.json", """
            {"environment":"kveldstad","cpuModel":"i5-8500T","cpus":4,"memoryBytes":2147483648,
             "postgresSettings":{"shared_buffers":"1GB"},"extras":{"storage":"nvme <ssd>"}}""");
        write(ramp, "summary.json", """
            {"scenario":"ramp","seconds":600,"executed":225000,"p50Ms":12,"p99Ms":40,"walBytes":3.0E8,"roundTrips":150000,
             "options":{"rate":250},"settings":{"autovacuum_naptime":"60s"},
             "steps":[{"rate":250,"completedPerSec":250,"p99Ms":30,"healthy":true},
                      {"rate":500,"completedPerSec":480,"p99Ms":1200,"healthy":false}],
             "kneeRate":250,"rampStop":"p99 1200 ms over 1000 ms at 500/s",
             "indexes":[{"index":"run_queue_fifo_ready_idx","bytesEnd":16384,"bytesPeak":32768}]}""");
        write(ramp, "series.jsonl", """
            {"t":0,"completedPerSec":0,"p99Ms":0,"ready":0,"deadTuples":0,"runQueueBytes":0,"indexBytes":0}
            {"t":10,"completedPerSec":250,"p99Ms":30,"ready":3,"deadTuples":100,"runQueueBytes":1048576,"indexBytes":8192}
            {"t":20,"completedPerSec":480,"p99Ms":1200,"ready":900,"deadTuples":50,"runQueueBytes":2097152,"indexBytes":8192}
            """);
        Path cost = tmp.resolve("cost");
        Files.createDirectories(cost);
        write(cost, "meta.json", "{\"scenario\":\"cost\",\"gitCommit\":\"" + SHA + "\"}");
        write(cost, "summary.json", """
            {"scenario":"cost","metrics":{"all.push.walBytes":600,"all.drain.walBytes":700,
             "all.push.roundTrips":0.01,"all.drain.roundTrips":0.06,"fifo.drain.msPerClaim":1.5}}""");

        Path out = tmp.resolve("docs/report.html");
        VardeBenchmark.main(new String[] {"report", "--out=" + out, "--title=Test <report>",
            "--bundle-url=https://example.test/results/", ramp.toString(), cost.toString()});

        String html = Files.readString(out, StandardCharsets.UTF_8);
        assertThat(html).startsWith("<!doctype html>")
            .contains("<title>Test &lt;report&gt;</title>")
            .contains("https://github.com/khopland/varde/commit/" + SHA)
            .contains("https://example.test/results/bench-ramp-9e42e94")
            .contains("Ramp: knee 250/s", "knee 250/s")
            .contains("run_queue_fifo_ready_idx", "nvme &lt;ssd&gt;", "autovacuum_naptime=60s")
            .contains("msPerClaim", "1,300")
            .doesNotContain("secret", "<script", "src=\"http");
        assertThat(html.split("<svg ", -1)).hasSize(1 + 2 + 6);
    }

    @Test
    void countsTheDrainAfterStopWhenJudgingWhetherARunKeptUp(@TempDir Path tmp) throws Exception {
        Path behind = loadBundle(tmp, "behind", """
            {"scenario":"retry-heavy","seconds":900,"executed":4050000,"drainSecondsAfterStop":370,"p50Ms":17,
             "p99Ms":333000,"walBytes":6.0E9,"roundTrips":3200000,"options":{"rate":4500}}""");
        Path kept = loadBundle(tmp, "kept", """
            {"scenario":"soak-1h","seconds":1800,"executed":12960000,"drainSecondsAfterStop":1.4,"p50Ms":10,
             "p99Ms":900,"walBytes":1.8E10,"roundTrips":7000000,"options":{"rate":7200}}""");
        Path drained = loadBundle(tmp, "drained", """
            {"scenario":"backlog","seconds":68.7,"executed":1000000,"drainSecondsAfterStop":68.7,"p50Ms":0,
             "p99Ms":0,"walBytes":8.4E8,"roundTrips":155000,"options":{"rate":0}}""");

        Path out = tmp.resolve("report.html");
        VardeBenchmark.main(new String[] {"report", "--out=" + out, behind.toString(), kept.toString(),
            drained.toString()});

        assertThat(Files.readString(out, StandardCharsets.UTF_8))
            .contains("fell behind (70.9% of offered)", "kept up", "drained in");
    }

    private static Path loadBundle(Path tmp, String name, String summary) throws Exception {
        Path dir = tmp.resolve(name);
        Files.createDirectories(dir);
        write(dir, "meta.json", "{\"gitCommit\":\"" + SHA + "\"}");
        write(dir, "summary.json", summary);
        write(dir, "series.jsonl", "{\"t\":0,\"completedPerSec\":0,\"p99Ms\":0,\"ready\":0}\n");
        return dir;
    }

    @Test
    void refusesAnUnfinishedBundle(@TempDir Path tmp) {
        assertThatThrownBy(() -> ReportGenerator.run(new String[] {"--out=" + tmp.resolve("r.html"), tmp.toString()}))
            .hasMessageContaining("no summary.json");
    }

    @Test
    void niceRoundsUpToAReadableAxisTop() {
        assertThat(ReportGenerator.nice(0)).isEqualTo(1);
        assertThat(ReportGenerator.nice(7)).isEqualTo(10);
        assertThat(ReportGenerator.nice(1213)).isEqualTo(2000);
        assertThat(ReportGenerator.nice(2400)).isEqualTo(2500);
        assertThat(ReportGenerator.compact(7500)).isEqualTo("7.5k");
    }

    private static void write(Path dir, String file, String content) throws Exception {
        Files.writeString(dir.resolve(file), content, StandardCharsets.UTF_8);
    }
}
