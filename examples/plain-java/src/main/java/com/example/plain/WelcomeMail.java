package com.example.plain;

import java.sql.PreparedStatement;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class WelcomeMail implements TopicHandler<WelcomeMail.Mail> {

    static final TopicRef<Mail> TOPIC = TopicRef.of("welcome-mail", Mail.class);

    record Mail(String subject) {}

    private static final Logger log = LoggerFactory.getLogger(WelcomeMail.class);

    @Override
    public TopicRef<Mail> topic() {
        return TOPIC;
    }

    @Override
    public Decision handle(Task<Mail> task) throws InterruptedException {
        Thread.sleep(500); // stands in for a mail server. No database connection is held meanwhile
        log.info("Mail to {}: {}", task.identifier(), task.payload().subject());

        // Commits together with the task, so it happens once however often the task runs
        task.onCommit(conn -> {
            try (PreparedStatement update = conn.prepareStatement("UPDATE customer SET welcomed_at = now() WHERE email = ?")) {
                update.setString(1, task.identifier());
                update.executeUpdate();
            }
        });
        return Decision.success();
    }
}
