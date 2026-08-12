package com.example.inventoryservice.domain;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

/**
 * This service's own little projection of an order, assembled from two topics.
 *
 * The sku/quantity arrive on "order.events" and the go-ahead arrives on "payment.events".
 * Kafka only guarantees ordering *within* a partition of *one* topic, so those two halves
 * can land in either order (very visibly so after a restart, when both topics replay from
 * earliest at once). We record whichever half shows up first and only reserve once we hold
 * both - see InventoryService#tryReserve.
 */
@Entity
@Table(name = "reservations")
@Getter
@NoArgsConstructor
public class Reservation {

    @Id
    @GeneratedValue
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID orderId;

    /** Null until the OrderCreated event has been seen. */
    private String productSku;

    private Integer quantity;

    @Column(nullable = false)
    private boolean paymentConfirmed;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    private String failureReason;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    public Reservation(UUID orderId) {
        Instant now = Instant.now();
        this.orderId = orderId;
        this.paymentConfirmed = false;
        this.status = ReservationStatus.PENDING;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public void recordOrderLine(String productSku, Integer quantity) {
        this.productSku = productSku;
        this.quantity = quantity;
        touch();
    }

    public void recordPaymentConfirmed() {
        this.paymentConfirmed = true;
        touch();
    }

    /** Both halves present and we haven't already acted on this order. */
    public boolean isReadyToReserve() {
        return status == ReservationStatus.PENDING && paymentConfirmed && productSku != null;
    }

    public void markReserved() {
        this.status = ReservationStatus.RESERVED;
        touch();
    }

    public void markFailed(String reason) {
        this.status = ReservationStatus.FAILED;
        this.failureReason = reason;
        touch();
    }

    public void markAbandoned(String reason) {
        // Only meaningful while still pending - never walk back a completed reservation.
        if (status == ReservationStatus.PENDING) {
            this.status = ReservationStatus.ABANDONED;
            this.failureReason = reason;
            touch();
        }
    }

    private void touch() {
        this.updatedAt = Instant.now();
    }
}
