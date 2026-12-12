package io.github.khopland.varde.junit;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.CompressingPayloadCodecs;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class CompressedPayloadTest {

    private static final TopicRef<String> DOCS = TopicRef.of("compressed-docs", String.class);
    private static final String LARGE = "lorem ipsum dolor sit amet ".repeat(400);

    private final List<String> received = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .codecs(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).build())
        .topic(DOCS, TopicOptions.builder().retryPolicy(RetryPolicy.none()).build(), task -> {
            received.add(task.payload());
            return task.identifier().startsWith("bad") ? Decision.deadLetter(new IllegalStateException("no")) : Decision.success();
        }));

    @Test
    void storesLargePayloadsCompressedAndHandlersSeeTheOriginal() throws SQLException {
        ext.varde().push(TaskDraft.of(DOCS, "big", LARGE));
        ext.varde().push(TaskDraft.of(DOCS, "small", "tiny"));

        Stored big = stored("big");
        Stored small = stored("small");
        assertThat(big.contentType()).isEqualTo("text+gzip");
        assertThat(big.length()).isLessThan(LARGE.length() / 10);
        assertThat(small.length()).isEqualTo(4);

        ext.tester().drain(DOCS);

        assertThat(received).containsExactlyInAnyOrder(LARGE, "tiny");
    }

    @Test
    void deadLetterPayloadsCanBeDecompressedFromTheAdminApi() {
        ext.varde().push(TaskDraft.of(DOCS, "bad-1", LARGE));
        ext.tester().drain(DOCS);

        VardeAdmin.DeadLetterTask dead = ext.varde().admin().deadLetters(DOCS, 10).getFirst();

        assertThat(dead.contentType()).isEqualTo("text+gzip");
        assertThat(new String(CompressingPayloadCodecs.decompress(Objects.requireNonNull(dead.payload())), StandardCharsets.UTF_8))
            .isEqualTo(LARGE);
    }

    private record Stored(String contentType, int length) {}

    private Stored stored(String identifier) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT content_type, octet_length(payload) FROM varde.task_body WHERE identifier = ?")) {
            ps.setString(1, identifier);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return new Stored(rs.getString(1), rs.getInt(2));
            }
        }
    }
}
