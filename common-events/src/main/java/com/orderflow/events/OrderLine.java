package com.orderflow.events;

import java.util.UUID;

/** One product and quantity of an order, as carried in inventory commands. */
public record OrderLine(UUID productId, int quantity) {
}
