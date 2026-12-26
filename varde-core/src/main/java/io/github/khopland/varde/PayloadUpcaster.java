package io.github.khopland.varde;

/**
 * Turns a payload of one version into the next version of it; see {@link PayloadUpcasters}. It runs each time an old task is
 * decoded, so it must give the same result each time and touch nothing outside of it.
 *
 * @param <F> the old payload type
 * @param <T> the next one
 */
@FunctionalInterface
public interface PayloadUpcaster<F, T> {

    T upcast(F old);
}
