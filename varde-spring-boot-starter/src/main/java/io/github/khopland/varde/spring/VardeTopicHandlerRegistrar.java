package io.github.khopland.varde.spring;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;

/**
 * Optional SPI bean used by auto-configurations (such as {@link VardeCryptoAutoConfiguration}) to
 * intercept and register specialized {@link TopicSpec} handler beans before {@link Varde#start()}.
 */
@FunctionalInterface
public interface VardeTopicHandlerRegistrar {

    /**
     * Attempts to register {@code bean} on {@code varde}.
     *
     * @return {@code true} if this registrar handled {@code bean}, {@code false} otherwise
     */
    boolean tryRegister(Varde varde, TopicSpec<?> bean);
}
