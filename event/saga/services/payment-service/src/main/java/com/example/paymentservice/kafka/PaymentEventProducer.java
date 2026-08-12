package com.example.paymentservice.kafka;

import com.example.paymentservice.kafka.event.PaymentCompletedEvent;
import com.example.paymentservice.kafka.event.PaymentFailedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventProducer {

    private static final String TOPIC = "payment.events";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishCompleted(PaymentCompletedEvent event) {
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event)
                .whenComplete((result, ex) -> logResult(event.orderId(), ex));
    }

    public void publishFailed(PaymentFailedEvent event) {
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event)
                .whenComplete((result, ex) -> logResult(event.orderId(), ex));
    }

    private void logResult(java.util.UUID orderId, Throwable ex) {
        if (ex != null) {
            log.error("Failed to publish payment event for order {}", orderId, ex);
        } else {
            log.info("Published payment event for order {}", orderId);
        }
    }
}
