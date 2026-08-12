package com.example.inventoryservice.kafka;

import com.example.inventoryservice.kafka.event.OrderCreatedEvent;
import com.example.inventoryservice.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final InventoryService inventoryService;

    /**
     * We subscribe to order.events purely to learn what to reserve - the sku and quantity
     * live nowhere else. Nothing is reserved here; that waits for payment confirmation.
     */
    @KafkaListener(topics = "order.events", groupId = "inventory-service")
    public void onOrderEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        if (event instanceof OrderCreatedEvent created) {
            log.info("Noted order line for order {}: {} x {}",
                    created.orderId(), created.quantity(), created.productSku());
            inventoryService.onOrderLine(created.orderId(), created.productSku(), created.quantity());
        } else {
            log.warn("Received unexpected order event type: {}", event == null ? "null" : event.getClass());
        }
    }
}
