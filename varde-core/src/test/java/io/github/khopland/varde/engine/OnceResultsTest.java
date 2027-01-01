package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/** How much the steps of one task may save, whatever has become of them so far. */
class OnceResultsTest {

    private final OnceResults results = new OnceResults(null);

    @Test
    void aStepCountsWhileItRunsWhileItIsStagedAndOnceItIsSaved() {
        for (int i = 0; i < OnceResults.MAX_STEPS; i++) {
            assertThat(results.begin("step " + i)).isNull();
            if (i % 3 > 0) {
                results.end("step " + i);
            }
            if (i % 3 == 1) {
                results.putPending("step " + i, "text ");
            } else if (i % 3 == 2) {
                results.put("step " + i, "text ");
            }
        }
        assertThatThrownBy(() -> results.begin("more")).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("'more' is one more");
        assertThat(results.begin("step 2")).as("it is not a new one").isEqualTo("text ");
    }

    @Test
    void resultsMayTakeExactlyTheLimit() {
        int around = results.committedWith("a", "").length();
        assertThat(results.committedWith("a", "x".repeat(OnceResults.MAX_LENGTH - around))).hasSize(OnceResults.MAX_LENGTH);
        assertThatThrownBy(() -> results.committedWith("a", "x".repeat(OnceResults.MAX_LENGTH - around + 1)))
            .hasMessageContaining("would take " + (OnceResults.MAX_LENGTH + 1));
    }

    /** If its transaction commits, both are saved. */
    @Test
    void aStagedResultTakesSpaceButIsNotSavedWithAnother() {
        String half = "x".repeat(OnceResults.MAX_LENGTH / 2);
        results.putPending("staged", half);
        assertThatThrownBy(() -> results.committedWith("next", half)).hasMessageContaining("would take ");
        assertThat(results.committedWith("next", "y")).contains("next").doesNotContain("staged");
    }
}
