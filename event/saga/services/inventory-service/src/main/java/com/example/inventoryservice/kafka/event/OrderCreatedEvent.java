package com.example.inventoryservice.kafka.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Consumed from "order.events" - this is where the sku/quantity to reserve comes from. */
public record OrderCreatedEvent(
        String eventId,
        UUID orderId,
        String customerId,
        String productSku,
        Integer quantity,
        BigDecimal amount,
        Instant occurredAt
) {
}
