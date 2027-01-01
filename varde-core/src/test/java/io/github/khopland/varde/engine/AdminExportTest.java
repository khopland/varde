package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.TaskExport.EncodedValue;
import io.github.khopland.varde.TaskExport.ExportedSignal;
import io.github.khopland.varde.TaskExport.OnceResult;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Reads what the engine keeps in {@code system_meta}. "aGk=" is "hi" in Base64. */
class AdminExportTest {

    private static final EncodedValue HI = EncodedValue.of("text plain", "hi".getBytes(StandardCharsets.UTF_8));

    private static String stored(String value) {
        return HeadersJson.encode(Map.of("a", value));
    }

    @Test
    void aContentTypeMayHaveSpaces() {
        assertThat(AdminExport.decodeOnce(stored("text plain aGk="))).isEqualTo(Map.of("a", OnceResult.of(HI)));
        assertThat(AdminExport.decodeSignals(stored("mark text plain aGk="))).isEqualTo(Map.of("a", ExportedSignal.received(HI)));
    }

    @Test
    void aSignalMayHaveNoPayloadOrNeverCome() {
        assertThat(AdminExport.decodeSignals(stored("mark"))).isEqualTo(Map.of("a", ExportedSignal.received(null)));
        assertThat(AdminExport.decodeSignals(stored(""))).isEqualTo(Map.of("a", ExportedSignal.timedOut()));
        assertThat(AdminExport.decodeSignals(null)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"aGk=", " aGk="})
    void saysWhichStepCannotBeRead(String value) {
        assertThatThrownBy(() -> AdminExport.decodeOnce(stored(value))).isInstanceOf(IllegalStateException.class)
            .hasMessage("Malformed stored once result for step 'a'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"mark aGk=", " aGk="})
    void saysWhichSignalCannotBeRead(String value) {
        assertThatThrownBy(() -> AdminExport.decodeSignals(stored(value))).isInstanceOf(IllegalStateException.class)
            .hasMessage("Malformed stored signal 'a'");
    }
}
