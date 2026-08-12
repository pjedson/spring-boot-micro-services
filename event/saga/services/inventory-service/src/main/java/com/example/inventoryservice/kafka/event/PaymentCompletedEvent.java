package com.example.inventoryservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "payment.events" - the trigger to actually reserve stock. */
public record PaymentCompletedEvent(
        String eventId,
        UUID orderId,
        String paymentId,
        Instant occurredAt
) {
}
