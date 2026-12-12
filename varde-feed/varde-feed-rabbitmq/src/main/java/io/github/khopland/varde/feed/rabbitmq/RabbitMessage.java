package io.github.khopland.varde.feed.rabbitmq;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.GetResponse;

/**
 * A message pulled from a RabbitMQ queue.
 */
public final class RabbitMessage {

    private final long deliveryTag;
    private final String exchange;
    private final String routingKey;
    private final boolean redelivered;
    private final byte[] body;
    private final AMQP.BasicProperties properties;

    public RabbitMessage(
        long deliveryTag,
        String exchange,
        String routingKey,
        boolean redelivered,
        byte[] body,
        AMQP.BasicProperties properties
    ) {
        this.deliveryTag = deliveryTag;
        this.exchange = Objects.requireNonNull(exchange, "exchange");
        this.routingKey = Objects.requireNonNull(routingKey, "routingKey");
        this.redelivered = redelivered;
        this.body = Objects.requireNonNull(body, "body").clone();
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    static RabbitMessage from(GetResponse response) {
        return new RabbitMessage(
            response.getEnvelope().getDeliveryTag(),
            response.getEnvelope().getExchange(),
            response.getEnvelope().getRoutingKey(),
            response.getEnvelope().isRedeliver(),
            response.getBody(),
            response.getProps()
        );
    }

    public long deliveryTag() {
        return deliveryTag;
    }

    public String exchange() {
        return exchange;
    }

    public String routingKey() {
        return routingKey;
    }

    public boolean redelivered() {
        return redelivered;
    }

    public byte[] body() {
        return body.clone();
    }

    public AMQP.BasicProperties properties() {
        return properties;
    }

    /** Decodes the body as UTF-8 text. */
    public String bodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }
}
