package com.example.orderservice.kafka.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Published to the "order.events" topic when a new order is created.
 * Keyed by orderId so all events for the same order land on the same partition.
 */
public record OrderCreatedEvent(
        String eventId,
        UUID orderId,
        String customerId,
        String productSku,
        Integer quantity,
        BigDecimal amount,
        Instant occurredAt
) {
    public static OrderCreatedEvent from(com.example.orderservice.domain.Order order) {
        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                order.getId(),
                order.getCustomerId(),
                order.getProductSku(),
                order.getQuantity(),
                order.getAmount(),
                Instant.now()
        );
    }
}
