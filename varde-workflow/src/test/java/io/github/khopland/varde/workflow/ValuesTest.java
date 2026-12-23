package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.workflow.Values.Stored;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;

/** What a run stores can be read back, or says what to do when it cannot. */
final class ValuesTest {

    sealed interface Shape {}

    record Circle(int radius) implements Shape {}

    record Square(int side) implements Shape {}

    enum Size { SMALL, LARGE { } }

    private static final Values JSON = new Values(Map.of(), new JacksonPayloadCodecs(JsonMapper.builder().build()));
    /** An engine whose codecs know no type at all. */
    private static final Values BARE = new Values(Map.of(), _ -> null);

    private static @Nullable Object roundTrip(Values values, Object value, Type declared) {
        return values.decode("x", values.encode("x", value, declared), declared);
    }

    static Stream<Object> scalars() {
        return Stream.of(7, 7L, (short) 7, (byte) 7, 1.5d, 1.5f, true, 'c', new BigDecimal("1.10"), BigInteger.TEN,
            new UUID(1, 2), Instant.parse("2026-01-02T03:04:05.123456Z"), Duration.ofMillis(1500), LocalDate.of(2026, 2, 28),
            Size.SMALL, Size.LARGE);
    }

    @ParameterizedTest
    @MethodSource("scalars")
    void simpleValuesNeedNoCodec(Object value) {
        Class<?> type = value instanceof Enum<?> e ? e.getDeclaringClass() : value.getClass();
        assertThat(roundTrip(BARE, value, type)).isEqualTo(value);
        assertThat(roundTrip(BARE, value, Object.class)).as("declared as Object").isEqualTo(value);
        assertThat(roundTrip(JSON, value, type)).as("with Jackson").isEqualTo(value);
    }

    @Test
    void aPrimitiveIsStoredAsItsWrapper() {
        assertThat(roundTrip(BARE, 7, int.class)).isEqualTo(7);
    }

    @Test
    void aValueRemembersThatItIsOfAMoreSpecificClassThanTheStepDeclares() {
        Stored circle = JSON.encode("x", new Circle(3), Shape.class);
        assertThat(circle.type()).isEqualTo(Circle.class.getName());
        assertThat(JSON.decode("x", circle, Shape.class)).isEqualTo(new Circle(3));

        assertThat(JSON.encode("x", new Circle(3), Circle.class).type()).as("nothing to remember").isNull();
    }

    @Test
    void collectionsNeedTheTypeOfTheirElements() {
        Type circles = new TypeRef<List<Circle>>() {}.type();
        assertThat(roundTrip(JSON, List.of(new Circle(1)), circles)).isEqualTo(List.of(new Circle(1)));
        Type wild = new TypeRef<List<? extends Circle>>() {}.type();
        assertThat(roundTrip(JSON, List.of(new Circle(1)), wild)).isEqualTo(List.of(new Circle(1)));
        Type arrays = new TypeRef<List<Circle>[]>() {}.type();
        assertThat((Object[]) roundTrip(JSON, new List<?>[] {List.of(new Circle(1))}, arrays))
            .containsExactly(List.of(new Circle(1)));

        for (Object value : List.of(List.of("a"), Map.of("a", 1), Optional.of("a"))) {
            assertThatThrownBy(() -> JSON.encode("Step 'load'", value, Object.class))
                .isInstanceOf(CheckpointException.class)
                .hasMessageContaining("Step 'load' is a " + value.getClass().getName())
                .hasMessageContaining("Workflow.Key.of(");
        }
    }

    @Test
    void aTypeWithoutACodecSaysHowToRegisterOne() {
        assertThatThrownBy(() -> BARE.encode("Step 'load'", new Circle(3), Circle.class))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("No PayloadCodec can store Step 'load' (" + Circle.class.getName())
            .hasMessageContaining("Varde.builder(ds).codecs(");
    }

    @Test
    void nothingCanBeStoredAsNull() {
        assertThat(JSON.decode("x", JSON.encode("x", null, Circle.class), Circle.class)).isNull();
    }

    @Test
    void aValueOfAnotherClassThanTheStepNowDeclaresIsAnError() {
        Stored circle = JSON.encode("x", new Circle(3), Shape.class);
        assertThatThrownBy(() -> JSON.decode("Step 'draw'", circle, Square.class))
            .isInstanceOf(CheckpointException.class)
            .hasMessage("Step 'draw' holds a " + Circle.class.getName() + ", which is not a " + Square.class.getName());
    }

    @Test
    void aValueFromAnotherCodecIsAnError() {
        Stored text = BARE.encode("x", 7, Integer.class);
        assertThatThrownBy(() -> JSON.decode("Step 'count'", text, Integer.class))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("Step 'count' was stored as 'text', but the codec for java.lang.Integer now produces");
    }

    @Test
    void aClassThatIsGoneIsFoundThroughItsAlias() {
        Stored circle = JSON.encode("x", new Circle(3), Shape.class);
        Stored old = new Stored("com.example.OldCircle", circle.contentType(), circle.bytes());

        assertThatThrownBy(() -> JSON.decode("Step 'draw'", old, Shape.class))
            .isInstanceOf(CheckpointException.class)
            .hasMessageContaining("Step 'draw' holds a com.example.OldCircle, which no longer exists")
            .hasMessageContaining("typeAlias(\"com.example.OldCircle\", NewName.class)")
            .hasCauseInstanceOf(ClassNotFoundException.class);

        Values aliased = new Values(Map.of("com.example.OldCircle", Circle.class),
            new JacksonPayloadCodecs(JsonMapper.builder().build()));
        assertThat(aliased.decode("x", old, Shape.class)).isEqualTo(new Circle(3));
    }
}
