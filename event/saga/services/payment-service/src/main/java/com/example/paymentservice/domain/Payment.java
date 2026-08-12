package com.example.paymentservice.domain;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Payment {

    @Id
    @GeneratedValue
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID orderId;

    @Column(nullable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    private String failureReason;

    @Column(nullable = false)
    private Instant createdAt;

    public static Payment success(UUID orderId, BigDecimal amount) {
        return new Payment(null, orderId, amount, PaymentStatus.COMPLETED, null, Instant.now());
    }

    public static Payment failure(UUID orderId, BigDecimal amount, String reason) {
        return new Payment(null, orderId, amount, PaymentStatus.FAILED, reason, Instant.now());
    }
}
