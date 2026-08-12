package com.example.paymentservice.kafka;

import com.example.paymentservice.domain.Payment;
import com.example.paymentservice.kafka.event.OrderCreatedEvent;
import com.example.paymentservice.kafka.event.PaymentCompletedEvent;
import com.example.paymentservice.kafka.event.PaymentFailedEvent;
import com.example.paymentservice.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    // Mock "declined" threshold purely so you can see the failure/compensation path in action.
    private static final BigDecimal DECLINE_ABOVE = new BigDecimal("10000");

    private final PaymentRepository paymentRepository;
    private final PaymentEventProducer paymentEventProducer;

    /**
     * Phase 0 note: the existsByOrderId check below is a minimal idempotency guard.
     * It is NOT safe under concurrent re-delivery (race condition). Phase 2 replaces
     * this with a proper processed-events table + unique constraint pattern.
     */
    @KafkaListener(topics = "order.events", groupId = "payment-service")
    @Transactional
    public void onOrderCreated(OrderCreatedEvent event) {
        if (paymentRepository.existsByOrderId(event.orderId())) {
            log.info("Order {} already processed, skipping (duplicate delivery)", event.orderId());
            return;
        }

        log.info("Processing payment for order {} amount {}", event.orderId(), event.amount());

        if (event.amount().compareTo(DECLINE_ABOVE) > 0) {
            Payment payment = paymentRepository.save(
                    Payment.failure(event.orderId(), event.amount(), "amount exceeds mock decline threshold"));
            paymentEventProducer.publishFailed(
                    PaymentFailedEvent.from(event.orderId(), payment.getFailureReason()));
            return;
        }

        Payment payment = paymentRepository.save(Payment.success(event.orderId(), event.amount()));
        paymentEventProducer.publishCompleted(PaymentCompletedEvent.from(event.orderId(), payment.getId()));
    }
}
