package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.util.ClassUtils;

/** Connects Logback with a {@link Varde} that keeps the log lines of failed attempts. */
final class FailureLogConnection implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(FailureLogConnection.class);

    private final boolean attached;

    FailureLogConnection(Varde varde) {
        boolean wanted = varde instanceof VardeEngine engine && engine.keepsFailureLogs();
        attached = wanted && ClassUtils.isPresent("ch.qos.logback.classic.LoggerContext", getClass().getClassLoader())
            && FailureLogAppender.attach();
        if (wanted && !attached) {
            log.warn("Varde can only keep the log lines of failed attempts by itself with Logback. For another logging framework, "
                + "write an appender that passes them on to TopicScope.log(), or set varde.failure-logs.enabled=false");
        }
    }

    @Override
    public void destroy() {
        if (attached) {
            FailureLogAppender.detach();
        }
    }
}
