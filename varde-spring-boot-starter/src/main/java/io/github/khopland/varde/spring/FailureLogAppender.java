package io.github.khopland.varde.spring;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.extension.TaskLog;
import org.slf4j.LoggerFactory;

/**
 * Passes what is logged while a task runs on to {@link TopicScope#log()}. It sits on the root logger, so it gets what the
 * application logs anyway, but for loggers with {@code additivity=false}.
 */
final class FailureLogAppender extends UnsynchronizedAppenderBase<ILoggingEvent> {

    private static final String NAME = "varde-failure-logs";

    /** Application contexts that use the appender. There is one per JVM, as Logback has, so that no line comes twice. */
    private static int users;

    /** Returns false if the application does not log with Logback. */
    static synchronized boolean attach() {
        if (!(LoggerFactory.getILoggerFactory() instanceof LoggerContext context)) {
            return false;
        }
        users++;
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        if (root.getAppender(NAME) == null) {
            FailureLogAppender appender = new FailureLogAppender();
            appender.setName(NAME);
            appender.setContext(context);
            appender.start();
            root.addAppender(appender);
        }
        return true;
    }

    static synchronized void detach() {
        if (--users == 0 && LoggerFactory.getILoggerFactory() instanceof LoggerContext context) {
            context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).detachAppender(NAME);
        }
    }

    @Override
    protected void append(ILoggingEvent event) {
        TaskLog log = TopicScope.log();
        if (log != null) {
            IThrowableProxy thrown = event.getThrowableProxy();
            String message = event.getFormattedMessage();
            log.add(event.getInstant(), event.getLevel().toString(), event.getLoggerName(), thrown == null ? message
                : message + "\n" + thrown.getClassName() + (thrown.getMessage() != null ? ": " + thrown.getMessage() : ""));
        }
    }
}
