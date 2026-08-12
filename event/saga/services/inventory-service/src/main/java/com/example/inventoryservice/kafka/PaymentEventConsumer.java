package com.example.inventoryservice.kafka;

import com.example.inventoryservice.kafka.event.PaymentCompletedEvent;
import com.example.inventoryservice.kafka.event.PaymentFailedEvent;
import com.example.inventoryservice.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventConsumer {

    private final InventoryService inventoryService;

    @KafkaListener(topics = "payment.events", groupId = "inventory-service")
    public void onPaymentEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        if (event instanceof PaymentCompletedEvent completed) {
            inventoryService.onPaymentConfirmed(completed.orderId());
        } else if (event instanceof PaymentFailedEvent failed) {
            inventoryService.onPaymentFailed(failed.orderId(), failed.reason());
        } else {
            log.warn("Received unknown payment event type: {}", event == null ? "null" : event.getClass());
        }
    }
}
