package com.example.shippingservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "inventory.events" - the trigger to schedule a delivery. */
public record InventoryReservedEvent(
        String eventId,
        UUID orderId,
        String productSku,
        Integer quantity,
        Instant occurredAt
) {
}
