package com.example.paymentservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Published to "payment.events" when a mock charge fails. */
public record PaymentFailedEvent(
        String eventId,
        UUID orderId,
        String reason,
        Instant occurredAt
) {
    public static PaymentFailedEvent from(UUID orderId, String reason) {
        return new PaymentFailedEvent(java.util.UUID.randomUUID().toString(), orderId, reason, Instant.now());
    }
}
