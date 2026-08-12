package com.example.shippingservice.kafka;

import com.example.shippingservice.kafka.event.InventoryReservationFailedEvent;
import com.example.shippingservice.kafka.event.InventoryReservedEvent;
import com.example.shippingservice.service.ShippingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryEventConsumer {

    private final ShippingService shippingService;

    @KafkaListener(topics = "inventory.events", groupId = "shipping-service")
    public void onInventoryEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        if (event instanceof InventoryReservedEvent reserved) {
            shippingService.scheduleShipment(reserved.orderId(), reserved.productSku(), reserved.quantity());
        } else if (event instanceof InventoryReservationFailedEvent failed) {
            // Nothing to ship. order-service owns the compensation (cancelling the order).
            log.info("No shipment for order {} - reservation failed: {}", failed.orderId(), failed.reason());
        } else {
            log.warn("Received unknown inventory event type: {}", event == null ? "null" : event.getClass());
        }
    }
}
