package com.example.paymentservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Published to "payment.events" when a mock charge succeeds. */
public record PaymentCompletedEvent(
        String eventId,
        UUID orderId,
        String paymentId,
        Instant occurredAt
) {
    public static PaymentCompletedEvent from(UUID orderId, UUID paymentId) {
        return new PaymentCompletedEvent(java.util.UUID.randomUUID().toString(), orderId, paymentId.toString(), Instant.now());
    }
}
