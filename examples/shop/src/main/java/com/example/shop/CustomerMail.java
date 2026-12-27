package com.example.shop;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class CustomerMail implements TopicHandler<CustomerMail.Mail> {

    public static final TopicRef<Mail> TOPIC = TopicRef.of("customer-mail", Mail.class);

    public record Mail(String to, String text) {}

    private static final Logger log = LoggerFactory.getLogger(CustomerMail.class);

    @Override
    public TopicRef<Mail> topic() {
        return TOPIC;
    }

    @Override
    public Decision handle(Task<Mail> task) {
        log.info("Mail to {} about order {}: {}", task.payload().to(), task.identifier(), task.payload().text());
        return Decision.success();
    }
}
