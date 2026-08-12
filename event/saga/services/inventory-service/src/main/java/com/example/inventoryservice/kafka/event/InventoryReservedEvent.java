package com.example.inventoryservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Published to "inventory.events" when stock was successfully held for an order. */
public record InventoryReservedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        Instant occurredAt
) {
    public static InventoryReservedEvent from(UUID orderId, String productSku, Integer quantity) {
        return new InventoryReservedEvent(UUID.randomUUID().toString(), orderId, productSku, quantity, Instant.now());
    }
}
