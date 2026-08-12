package com.example.orderservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "payment.events". Triggers order cancellation (saga compensation). */
public record PaymentFailedEvent(
        String eventId,
        UUID orderId,
        String reason,
        Instant occurredAt
) {
}
