package com.example.shippingservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Consumed from "inventory.events" and then ignored - there is nothing to ship.
 *
 * It still needs a local copy plus a TYPE_MAPPINGS entry: this token shares a topic with
 * InventoryReserved, and an unmapped __TypeId__ is treated as a class name, which would
 * fail deserialization and (with no DLT wired up yet) retry forever.
 */
public record InventoryReservationFailedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        String reason,
        Instant occurredAt
) {
}
