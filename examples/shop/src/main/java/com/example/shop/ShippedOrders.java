package com.example.shop;

import io.github.khopland.varde.feed.PublishedFeed;

/** Tells others which orders have been shipped. {@link ShippedOrdersConfiguration} says where to. */
public interface ShippedOrders extends PublishedFeed<ShippedOrders.Shipped> {

    record Shipped(String product, int cents, String parcel) {}
}
