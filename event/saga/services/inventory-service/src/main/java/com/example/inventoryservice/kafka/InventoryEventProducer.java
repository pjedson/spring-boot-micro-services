package com.example.inventoryservice.kafka;

import com.example.inventoryservice.kafka.event.InventoryReservationFailedEvent;
import com.example.inventoryservice.kafka.event.InventoryReservedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryEventProducer {

    private static final String TOPIC = "inventory.events";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishReserved(InventoryReservedEvent event) {
        // Keyed by orderId like every other topic - downstream ordering per order depends on it.
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event)
                .whenComplete((result, ex) -> logResult(event.orderId(), ex));
    }

    public void publishReservationFailed(InventoryReservationFailedEvent event) {
        kafkaTemplate.send(TOPIC, event.orderId().toString(), event)
                .whenComplete((result, ex) -> logResult(event.orderId(), ex));
    }

    private void logResult(UUID orderId, Throwable ex) {
        if (ex != null) {
            log.error("Failed to publish inventory event for order {}", orderId, ex);
        } else {
            log.info("Published inventory event for order {}", orderId);
        }
    }
}
