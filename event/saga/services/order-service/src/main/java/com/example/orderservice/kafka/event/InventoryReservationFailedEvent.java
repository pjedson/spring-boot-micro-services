package com.example.orderservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "inventory.events". Drives the second compensation path (cancel the order). */
public record InventoryReservationFailedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        String reason,
        Instant occurredAt
) {
}
