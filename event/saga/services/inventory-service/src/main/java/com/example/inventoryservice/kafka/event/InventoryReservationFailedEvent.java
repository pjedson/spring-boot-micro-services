package com.example.inventoryservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Published to "inventory.events" when stock could not be held (unknown sku or not enough
 * on hand). This is what drives the saga's compensation branch downstream.
 */
public record InventoryReservationFailedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        String reason,
        Instant occurredAt
) {
    public static InventoryReservationFailedEvent from(UUID orderId, String productSku, Integer quantity, String reason) {
        return new InventoryReservationFailedEvent(
                UUID.randomUUID().toString(), orderId, productSku, quantity, reason, Instant.now());
    }
}
