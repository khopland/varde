package io.github.khopland.varde.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;

import org.springframework.aot.hint.annotation.Reflective;

/**
 * Makes a method of a Spring bean the handler of a topic, for handlers that need no more than a method. The topic is a
 * {@link TopicSpec} interface, which also names it and gives the type of its payload, so producers push to it as to any
 * other topic:
 *
 * {@snippet :
 * interface SendWelcomeEmail extends TopicSpec<Signup> {}
 *
 * @Service
 * class Emails {
 *     @VardeTask(SendWelcomeEmail.class)
 *     void sendWelcome(Signup signup) { ... }
 * }
 *
 * varde.push(SendWelcomeEmail.class, signup.userId(), signup);
 * }
 *
 * <p>The method may take the payload, the {@link Task}, both or neither, in any order. It returns nothing, which
 * succeeds, or a {@link Decision}. An exception it throws fails the attempt, which is retried as the topic's options say.
 * A call goes through the bean's proxy, so {@code @Transactional} and other advice on the method apply.
 *
 * <p>The topic's options come from the defaults and {@code varde.topics.<name>.*}. For options in code, batches or
 * pipelines, write a {@link TopicHandler} or {@code Pipeline} bean instead.
 */
@Documented
@Reflective
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface VardeTask {

    /** The topic whose tasks the method handles. */
    Class<? extends TopicSpec<?>> value();
}
