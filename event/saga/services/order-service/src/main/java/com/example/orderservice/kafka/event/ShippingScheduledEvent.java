package com.example.orderservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from "shipping.events" - the last happy-path step of the saga. */
public record ShippingScheduledEvent(
        String eventId,
        UUID orderId,
        String trackingNumber,
        String carrier,
        Instant estimatedDelivery,
        Instant occurredAt
) {
}
