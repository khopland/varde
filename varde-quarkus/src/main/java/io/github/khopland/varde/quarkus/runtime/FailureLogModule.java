package io.github.khopland.varde.quarkus.runtime;

import java.util.List;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.TaskLog;

import io.quarkus.runtime.LaunchMode;
import jakarta.inject.Singleton;
import org.jboss.logmanager.formatters.PatternFormatter;
import org.jspecify.annotations.Nullable;

/** Keeps the last lines that a task logged with an attempt that fails. */
@Singleton
public final class FailureLogModule implements VardeModule {
    private final VardeConfig.FailureLogs config;
    private final boolean wanted;
    private @Nullable Handler handler;

    FailureLogModule(VardeConfig config) {
        this.config = config.failureLogs();
        this.wanted = this.config.enabled().orElse(LaunchMode.current() == LaunchMode.DEVELOPMENT);
    }

    @Override
    public void configure(Varde.Builder builder) {
        if (wanted) {
            FailureLogs settings = FailureLogs.defaults().withMaxLines(config.maxLines()).withMaxBytes(config.maxBytes());
            for (String pattern : config.mask().orElse(List.of())) {
                settings = settings.withMask(Pattern.compile(pattern));
            }
            builder.failureLogs(settings);
        }
    }

    @Override
    public void register() {
        if (wanted) {
            handler = new Lines();
            Logger.getLogger("").addHandler(handler);
        }
    }

    @Override
    public void stop() {
        if (handler != null) {
            Logger.getLogger("").removeHandler(handler);
        }
    }

    /** Is on the root logger, so it gets what the application logs anyway. */
    private static final class Lines extends Handler {
        private static final PatternFormatter ONLY_THE_MESSAGE = new PatternFormatter("%s");

        @Override
        public void publish(LogRecord line) {
            TaskLog log = TopicScope.log();
            if (log != null) {
                String message = ONLY_THE_MESSAGE.format(line);
                Throwable thrown = line.getThrown();
                log.add(line.getInstant(), String.valueOf(line.getLevel()), String.valueOf(line.getLoggerName()),
                    thrown == null ? message : message + "\n" + thrown);
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }
}
