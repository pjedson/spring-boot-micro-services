package com.example.inventoryservice.domain;

public enum ReservationStatus {
    /** Waiting for the order line and/or the payment confirmation to arrive. */
    PENDING,
    RESERVED,
    /** Stock could not be held - unknown sku or not enough on hand. */
    FAILED,
    /** Payment failed upstream, so there is nothing to reserve. */
    ABANDONED
}
