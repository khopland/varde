package io.github.khopland.varde.spring;

import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.spring.VardeAdminController.PreconditionFailedException;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What the {@code If-Match} and {@code If-None-Match} headers of a rate limit mean, on a topic at revision 2 and one without. */
final class RateLimitPreconditionsTest {

    private static final String LIMITED = "limited";
    private static final String FREE = "free";

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    private RateLimitPreconditions preconditions;

    @BeforeEach
    void setTheLimitTwice() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("INSERT INTO varde.topic (name) VALUES ('limited'), ('free')");
        }
        VardeAdmin admin = ext.varde().admin();
        TopicAdmin topic = admin.topic(LIMITED);
        topic.setRateLimit(10, Duration.ofSeconds(1), 10);
        assertThat(topic.setRateLimit(20, Duration.ofSeconds(1), 20).revision()).isEqualTo(2);
        preconditions = new RateLimitPreconditions(admin);
    }

    @ParameterizedTest
    @ValueSource(strings = {"*", " * ", "\"2\"", "\"1\", \"2\"", "\"1\",\t\"2\" , \"3\"", "W/\"1\", \"2\""})
    void aWriteFindsTheRevisionThatItsHeaderLists(String header) {
        assertThat(preconditions.ifMatchRevision(LIMITED, header, null)).isEqualTo(2);
        assertThat(preconditions.ifMatchRevision(LIMITED, header, 2L)).as("and says the same in its body").isEqualTo(2);
    }

    @Test
    void aSingleRevisionIsLeftForTheWriteItselfToCheck() {
        assertThat(preconditions.ifMatchRevision(LIMITED, "\"7\"", null)).isEqualTo(7);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"1\", \"3\"", "W/\"2\"", "\"\"", "\"two\"", "\"0\"", "\"99999999999999999999\""})
    void aWriteFailsWithoutTheCurrentRevisionInItsHeader(String header) {
        assertThatThrownBy(() -> preconditions.ifMatchRevision(LIMITED, header, null))
            .isInstanceOf(PreconditionFailedException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"*", "\"1\", \"2\""})
    void aWriteThatExpectsALimitFailsWhenThereIsNone(String header) {
        assertThatThrownBy(() -> preconditions.ifMatchRevision(FREE, header, null))
            .isInstanceOf(PreconditionFailedException.class);
    }

    @ParameterizedTest
    @CsvSource(quoteCharacter = '\'', value = {"*, 0", "'\"2\"', 3", "'\"1\", \"2\"', 3"})
    void aHeaderAndABodyThatContradictEachOtherAreABadRequest(String header, long expectedRevision) {
        assertThatIllegalArgumentException()
            .isThrownBy(() -> preconditions.ifMatchRevision(LIMITED, header, expectedRevision))
            .withMessageContaining("conflicts with expectedRevision");
    }

    @Test
    void theBodyMayNameARevisionOfTheHeaderThatIsNoLongerCurrent() {
        assertThatThrownBy(() -> preconditions.ifMatchRevision(LIMITED, "\"1\", \"2\"", 1L))
            .isInstanceOf(PreconditionFailedException.class).hasMessageContaining("does not match expectedRevision");
    }

    @Test
    void aWriteWithIfNoneMatchFailsWhenTheCurrentRevisionIsListed() {
        assertThat(preconditions.ifNoneMatchRevision(FREE, "*", null)).as("only if there is none").isZero();
        assertThatIllegalArgumentException().isThrownBy(() -> preconditions.ifNoneMatchRevision(FREE, "*", 2L));

        assertThat(preconditions.ifNoneMatchRevision(LIMITED, "\"1\"", null)).isNull();
        assertThat(preconditions.ifNoneMatchRevision(LIMITED, "\"1\"", 2L)).isEqualTo(2);
        assertThat(preconditions.ifNoneMatchRevision(FREE, "\"2\"", null)).isNull();
        assertThatThrownBy(() -> preconditions.ifNoneMatchRevision(LIMITED, "\"1\", W/\"2\"", null))
            .isInstanceOf(PreconditionFailedException.class).hasMessage("Rate limit revision 2 matched If-None-Match");
    }

    @Test
    void aReadIsNotModifiedIfItsRevisionIsListed() {
        assertThat(RateLimitPreconditions.ifNoneMatches("*", 2)).isTrue();
        assertThat(RateLimitPreconditions.ifNoneMatches("W/\"2\"", 2)).isTrue();
        assertThat(RateLimitPreconditions.ifNoneMatches("\"1\", \"3\"", 2)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "2", "W/", "W/2", "\"2", "\"1\" \"2\"", "\"1\",", "\"1\", ", ","})
    void aMalformedHeaderIsABadRequest(String header) {
        assertThatIllegalArgumentException()
            .isThrownBy(() -> preconditions.ifMatchRevision(LIMITED, header, null))
            .withMessageStartingWith("Invalid If-Match header");
    }
}
