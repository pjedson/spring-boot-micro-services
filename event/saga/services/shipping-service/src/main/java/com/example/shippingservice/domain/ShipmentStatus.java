package com.example.shippingservice.domain;

public enum ShipmentStatus {
    SCHEDULED
    // Phase 1 stops here. IN_TRANSIT / DELIVERED would need a carrier webhook or a
    // scheduled job to drive them, neither of which exists yet.
}
