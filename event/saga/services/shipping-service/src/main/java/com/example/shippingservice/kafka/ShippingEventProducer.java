package com.example.shippingservice.kafka;

import com.example.shippingservice.kafka.event.ShippingScheduledEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class ShippingEventProducer {

    private static final String TOPIC = "shipping.events";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishScheduled(ShippingScheduledEvent event) {
        // Keyed by orderId like every other topic - downstream ordering per order depends on it.
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish shipping event for order {}", event.orderId(), ex);
                    } else {
                        log.info("Published shipping event for order {}", event.orderId());
                    }
                });
    }
}
