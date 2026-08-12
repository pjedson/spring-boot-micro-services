package com.example.shippingservice.kafka.event;

import java.time.Instant;
import java.util.UUID;

/** Published to "shipping.events" once a delivery slot has been booked. */
public record ShippingScheduledEvent(
        String eventId,
        UUID orderId,
        String trackingNumber,
        String carrier,
        Instant estimatedDelivery,
        Instant occurredAt
) {
    public static ShippingScheduledEvent from(UUID orderId, String trackingNumber, String carrier,
                                              Instant estimatedDelivery) {
        return new ShippingScheduledEvent(
                UUID.randomUUID().toString(), orderId, trackingNumber, carrier, estimatedDelivery, Instant.now());
    }
}
