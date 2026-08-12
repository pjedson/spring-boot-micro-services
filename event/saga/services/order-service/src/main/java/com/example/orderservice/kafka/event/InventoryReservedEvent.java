package com.example.orderservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "inventory.events". Local copy of inventory-service's record. */
public record InventoryReservedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        Instant occurredAt
) {
}
