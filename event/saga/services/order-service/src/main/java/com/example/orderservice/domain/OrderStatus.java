package com.example.orderservice.domain;

public enum OrderStatus {
    CREATED(0),
    PAYMENT_CONFIRMED(1),
    INVENTORY_RESERVED(2),
    SHIPPING_SCHEDULED(3),
    /**
     * Terminal, and deliberately ranked above every forward step so a compensation always
     * wins - and so a stale success event replayed afterwards can never un-cancel an order.
     */
    CANCELLED(99);

    private final int rank;

    OrderStatus(int rank) {
        this.rank = rank;
    }

    /**
     * Each stage of the saga arrives on a different topic, and Kafka only orders records
     * within one partition of one topic. So SHIPPING_SCHEDULED can in principle be processed
     * before INVENTORY_RESERVED. Comparing rank lets the order status only ever move forward.
     */
    public boolean isAfter(OrderStatus other) {
        return this.rank > other.rank;
    }
}
