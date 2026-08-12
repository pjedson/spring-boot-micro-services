package com.example.orderservice.kafka;

import com.example.orderservice.domain.OrderStatus;
import com.example.orderservice.kafka.event.PaymentCompletedEvent;
import com.example.orderservice.kafka.event.PaymentFailedEvent;
import com.example.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.apache.kafka.clients.consumer.ConsumerRecord;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventConsumer {

    private final OrderRepository orderRepository;

    /**
     * Phase 0 note: this consumer is NOT yet idempotent (Phase 2 adds a
     * processed_events table to guard against re-delivery / duplicate processing).
    
    @KafkaListener(topics = "payment.events", groupId = "order-service")
    @Transactional
    public void onPaymentEvent(Object event) {
        if (event instanceof PaymentCompletedEvent completed) {
            handleCompleted(completed);
        } else if (event instanceof PaymentFailedEvent failed) {
            handleFailed(failed);
        } else {
            log.warn("Received unknown payment event type: {}", event.getClass());
        }
    }



@KafkaListener(topics = "payment.events", groupId = "order-service")
@Transactional
public void onPaymentEvent(@Payload Object event) {
    if (event instanceof PaymentCompletedEvent completed) {
        handleCompleted(completed);
    } else if (event instanceof PaymentFailedEvent failed) {
        handleFailed(failed);
    } else {
        log.warn("Received unknown payment event type: {}", event.getClass());
    }
}
 */

@KafkaListener(topics = "payment.events", groupId = "order-service")
@Transactional
public void onPaymentEvent(ConsumerRecord<String, Object> record) {
    Object event = record.value();
    if (event instanceof PaymentCompletedEvent completed) {
        handleCompleted(completed);
    } else if (event instanceof PaymentFailedEvent failed) {
        handleFailed(failed);
    } else {
        log.warn("Received unknown payment event type: {}", event == null ? "null" : event.getClass());
    }
}

    private void handleCompleted(PaymentCompletedEvent event) {
        orderRepository.findById(event.orderId()).ifPresentOrElse(order -> {
            if (order.advanceTo(OrderStatus.PAYMENT_CONFIRMED)) {
                orderRepository.save(order);
                log.info("Order {} confirmed after payment {}", order.getId(), event.paymentId());
            }
        }, () -> log.warn("Received PaymentCompletedEvent for unknown order {}", event.orderId()));
    }

    private void handleFailed(PaymentFailedEvent event) {
        // Compensating action: cancel the order since payment did not succeed.
        orderRepository.findById(event.orderId()).ifPresentOrElse(order -> {
            if (order.advanceTo(OrderStatus.CANCELLED)) {
                orderRepository.save(order);
                log.info("Order {} cancelled - payment failed: {}", order.getId(), event.reason());
            }
        }, () -> log.warn("Received PaymentFailedEvent for unknown order {}", event.orderId()));
    }
}
