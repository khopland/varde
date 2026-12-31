package io.github.khopland.varde;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Captures a generic payload type at runtime, including parameterized types such as
 * {@code new TypeRef<List<OrderId>>() {}}.
 *
 * @param <T> the captured payload type
 */
public abstract class TypeRef<T extends @Nullable Object> {

    private final Type type;

    protected TypeRef() {
        Type superClass = getClass().getGenericSuperclass();
        if (!(superClass instanceof ParameterizedType pt)) {
            throw new IllegalArgumentException("TypeRef must be constructed with an explicit type argument");
        }
        this.type = pt.getActualTypeArguments()[0];
    }

    private TypeRef(Type type) {
        this.type = Objects.requireNonNull(type, "type");
    }

    public static <T> TypeRef<T> of(Class<T> type) {
        return new ConcreteTypeRef<>(type);
    }

    public static TypeRef<?> ofType(Type type) {
        return new ConcreteTypeRef<>(type);
    }

    /** The type of a list with elements of a type. */
    public static TypeRef<?> listOf(Type element) {
        return ofType(new ListType(element));
    }

    public Type type() {
        return type;
    }

    @Override
    public boolean equals(Object o) {
        return this == o || (o instanceof TypeRef<?> other && type.equals(other.type));
    }

    @Override
    public int hashCode() {
        return type.hashCode();
    }

    @Override
    public String toString() {
        return "TypeRef[" + type.getTypeName() + "]";
    }

    private static final class ConcreteTypeRef<T> extends TypeRef<T> {
        ConcreteTypeRef(Type type) {
            super(type);
        }
    }

    /** Equal to the JDK's own {@link ParameterizedType} for {@code List<E>}, and it to this one. */
    private record ListType(Type element) implements ParameterizedType {
        @Override
        public Type[] getActualTypeArguments() {
            return new Type[] { element };
        }

        @Override
        public Type getRawType() {
            return List.class;
        }

        @Override
        public @Nullable Type getOwnerType() {
            return null;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof ParameterizedType other
                && List.class.equals(other.getRawType())
                && other.getOwnerType() == null
                && List.of(element).equals(List.of(other.getActualTypeArguments()));
        }

        @Override
        public int hashCode() {
            return List.of(element).hashCode() ^ List.class.hashCode();
        }

        @Override
        public String toString() {
            return List.class.getName() + "<" + element.getTypeName() + ">";
        }
    }
}
