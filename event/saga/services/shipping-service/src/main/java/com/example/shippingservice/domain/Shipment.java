package com.example.shippingservice.domain;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

@Entity
@Table(name = "shipments")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Shipment {

    private static final String CARRIER = "MOCK-EXPRESS";
    private static final int DELIVERY_DAYS = 3;

    @Id
    @GeneratedValue
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID orderId;

    @Column(nullable = false)
    private String productSku;

    @Column(nullable = false)
    private Integer quantity;

    @Column(nullable = false, unique = true)
    private String trackingNumber;

    @Column(nullable = false)
    private String carrier;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ShipmentStatus status;

    @Column(nullable = false)
    private Instant estimatedDelivery;

    @Column(nullable = false)
    private Instant createdAt;

    /** Mock booking: a made-up tracking number and a delivery date three days out. */
    public static Shipment schedule(UUID orderId, String productSku, Integer quantity) {
        Instant now = Instant.now();
        String trackingNumber = "TRK-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        return new Shipment(null, orderId, productSku, quantity, trackingNumber, CARRIER,
                ShipmentStatus.SCHEDULED, now.plus(DELIVERY_DAYS, ChronoUnit.DAYS), now);
    }
}
