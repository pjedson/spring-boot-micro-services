package com.example.inventoryservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Consumed from "payment.events". Nothing to reserve, but we still need to see it so the
 * half-built reservation row doesn't sit PENDING forever.
 */
public record PaymentFailedEvent(
        String eventId,
        UUID orderId,
        String reason,
        Instant occurredAt
) {
}
