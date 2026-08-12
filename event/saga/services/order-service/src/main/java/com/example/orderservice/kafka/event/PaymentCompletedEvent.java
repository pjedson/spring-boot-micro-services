package com.example.orderservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "payment.events". */
public record PaymentCompletedEvent(
        String eventId,
        UUID orderId,
        String paymentId,
        Instant occurredAt
) {
}
