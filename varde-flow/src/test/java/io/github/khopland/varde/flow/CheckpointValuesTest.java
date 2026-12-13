package io.github.khopland.varde.flow;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import io.github.khopland.varde.PayloadCodecs;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Type capture without a database, against Varde's built-in codecs only (no JSON). */
class CheckpointValuesTest {

    enum Planet {
        MERCURY,
        VENUS {
            @Override
            public String toString() {
                return "the evening star";
            }
        }
    }

    record Unknown(String v) {}

    private final PayloadCodecs builtIn = PayloadCodecs.builtIn();
    private final CheckpointValues values = new CheckpointValues(Map.of("com.acme.OldPlanet", Planet.class));

    private Object roundTrip(Object value) {
        CheckpointValues.Stored stored = values.encode("s", value, CheckpointValues.Declared.NONE, builtIn);
        return values.decode("s", stored, CheckpointValues.Declared.NONE, builtIn);
    }

    @Test
    void scalarsRoundTripWithoutAJsonCodec() {
        UUID id = UUID.randomUUID();
        Instant at = Instant.parse("2026-12-13T10:15:30Z");
        for (Object v : List.of(42, 7L, true, 2.5d, new BigDecimal("10.01"), id, at, "text", Planet.MERCURY, Planet.VENUS)) {
            assertThat(roundTrip(v)).isEqualTo(v);
        }
        assertThat(roundTrip(new byte[] {1, 2, 3})).isEqualTo(new byte[] {1, 2, 3});
    }

    @Test
    void enumConstantsWithBodiesStoreTheirEnumClass() {
        CheckpointValues.Stored stored = values.encode("s", Planet.VENUS, CheckpointValues.Declared.NONE, builtIn);
        assertThat(stored.valueType()).isEqualTo(Planet.class.getName());
        assertThat(stored.payload()).asString().isEqualTo("VENUS");
    }

    @Test
    void nullAndEmptyContainersUseMarkers() {
        assertThat(values.encode("s", null, CheckpointValues.Declared.NONE, builtIn).contentType()).isEqualTo("null");
        assertThat(roundTrip(new ArrayList<>())).isEqualTo(List.of());
        assertThat(roundTrip(Set.of())).isEqualTo(Set.of());
        assertThat(roundTrip(new LinkedHashMap<>())).isEqualTo(Map.of());
        assertThat(roundTrip(Optional.empty())).isEqualTo(Optional.empty());

        // A step declared to return a concrete collection type gets a fresh instance of it
        CheckpointValues.Stored stored = values.encode("s", List.of(), CheckpointValues.Declared.NONE, builtIn);
        Object replayed = values.decode("s", stored, CheckpointValues.Declared.ofReturnType(ArrayList.class), builtIn);
        assertThat(replayed).isInstanceOf(ArrayList.class);
    }

    @Test
    void nonEmptyRawContainersFailFast() {
        for (Object v : List.of(List.of(1), Map.of("a", 1), Set.of("x"), Optional.of("x"))) {
            assertThatThrownBy(() -> values.encode("s", v, CheckpointValues.Declared.NONE, builtIn))
                .isInstanceOf(CheckpointException.class)
                .hasMessageContaining("without element type information");
        }
    }

    @Test
    void aliasesResolveRenamedClassesAndMissingOnesExplainTheFix() {
        CheckpointValues.Stored renamed = new CheckpointValues.Stored("com.acme.OldPlanet", "text", "VENUS".getBytes());
        assertThat(values.decode("s", renamed, CheckpointValues.Declared.NONE, builtIn)).isEqualTo(Planet.VENUS);

        CheckpointValues.Stored missing = new CheckpointValues.Stored("com.acme.Gone", "text", "x".getBytes());
        assertThatThrownBy(() -> values.decode("s", missing, CheckpointValues.Declared.NONE, builtIn))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("typeAlias(\"com.acme.Gone\"");
    }

    @Test
    void storedTypeMustFitTheDeclaredReturnTypeAndCodec() {
        CheckpointValues.Stored number = values.encode("s", 5, CheckpointValues.Declared.NONE, builtIn);
        assertThatThrownBy(() -> values.decode("s", number, CheckpointValues.Declared.ofReturnType(String.class), builtIn))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("is not a java.lang.String");
        // Primitive return types accept their boxed values
        assertThat(values.decode("s", number, CheckpointValues.Declared.ofReturnType(int.class), builtIn)).isEqualTo(5);

        CheckpointValues.Stored relabeled = new CheckpointValues.Stored(Integer.class.getName(), "json", "5".getBytes());
        assertThatThrownBy(() -> values.decode("s", relabeled, CheckpointValues.Declared.NONE, builtIn))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("was stored as 'json'");
    }

    @Test
    void typesWithoutACodecExplainHowToRegisterOne() {
        assertThatThrownBy(() -> values.encode("s", new Unknown("x"), CheckpointValues.Declared.NONE, builtIn))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("No PayloadCodec");
    }
}
