package com.example.orderservice.domain;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "orders")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Order {

    @Id
    @GeneratedValue
    private UUID id;

    @Column(nullable = false)
    private String customerId;

    @Column(nullable = false)
    private String productSku;

    @Column(nullable = false)
    private Integer quantity;

    @Column(nullable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    public static Order newOrder(String customerId, String productSku, Integer quantity, BigDecimal amount) {
        Instant now = Instant.now();
        return new Order(null, customerId, productSku, quantity, amount, OrderStatus.CREATED, now, now);
    }

    /**
     * Moves the order forward, ignoring anything that would move it backwards.
     *
     * The saga's stages arrive from four different topics, so a late or replayed event can
     * show up out of order. Dropping those instead of applying them blindly keeps the status
     * monotonic. Returns whether the status actually changed, for logging.
     */
    public boolean advanceTo(OrderStatus next) {
        if (!next.isAfter(this.status)) {
            return false;
        }
        this.status = next;
        this.updatedAt = Instant.now();
        return true;
    }
}
