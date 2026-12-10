package io.github.khopland.varde;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Objects;

/**
 * Captures a generic payload type at runtime, including parameterized types such as
 * {@code new TypeRef<List<OrderId>>() {}}.
 *
 * @param <T> the captured payload type
 */
public abstract class TypeRef<T> {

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
}
