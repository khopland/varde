package com.example.shop;

import com.example.shop.ShippedOrders.Shipped;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.web.SequenceJsonFormat;
import io.github.khopland.varde.spring.PublishedFeedEndpoints;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

@Configuration
class ShippedOrdersConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ShippedOrdersConfiguration.class);

    /** The accounts are sent every order, in order, also those from while they were down. Others read when they like. */
    @Bean
    FeedPublication<Shipped> shippedOrdersPublication() {
        return FeedPublication.of(ShippedOrders.class)
            .to("accounts", events -> events.forEach(e -> log.info("To the accounts: {} cents for order {}", e.value().cents(), e.key())))
            .serve("/feeds/shipped-orders", SequenceJsonFormat.of());
    }

    /** Anyone may read it here. A real shop puts a filter in front. */
    @Bean
    RouterFunction<ServerResponse> feedRoutes(VardeFeeds feeds) {
        return PublishedFeedEndpoints.routes(feeds);
    }
}
