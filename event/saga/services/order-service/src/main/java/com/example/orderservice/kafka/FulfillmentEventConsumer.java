package com.example.orderservice.kafka;

import com.example.orderservice.domain.Order;
import com.example.orderservice.domain.OrderStatus;
import com.example.orderservice.kafka.event.InventoryReservationFailedEvent;
import com.example.orderservice.kafka.event.InventoryReservedEvent;
import com.example.orderservice.kafka.event.ShippingScheduledEvent;
import com.example.orderservice.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.function.Consumer;

/**
 * The back half of the saga. order-service owns the order's lifecycle, so it listens to the
 * downstream services' topics and folds their outcomes into the order's status - including
 * the compensation when inventory can't be reserved.
 *
 * Same Phase 0 caveat as PaymentEventConsumer: not idempotent yet. What saves it for now is
 * Order#advanceTo, which drops any event that would move the status sideways or backwards,
 * so a re-delivered event is a no-op rather than a corruption.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class FulfillmentEventConsumer {

    private final OrderRepository orderRepository;

    @KafkaListener(topics = "inventory.events", groupId = "order-service")
    @Transactional
    public void onInventoryEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        if (event instanceof InventoryReservedEvent reserved) {
            update(reserved.orderId(), "InventoryReservedEvent", order -> {
                if (order.advanceTo(OrderStatus.INVENTORY_RESERVED)) {
                    log.info("Order {} reserved {} x {}",
                            order.getId(), reserved.quantity(), reserved.productSku());
                }
            });
        } else if (event instanceof InventoryReservationFailedEvent failed) {
            // Compensating action: payment went through but the goods aren't there.
            update(failed.orderId(), "InventoryReservationFailedEvent", order -> {
                if (order.advanceTo(OrderStatus.CANCELLED)) {
                    log.info("Order {} cancelled - inventory reservation failed: {}",
                            order.getId(), failed.reason());
                }
            });
        } else {
            log.warn("Received unknown inventory event type: {}", event == null ? "null" : event.getClass());
        }
    }

    @KafkaListener(topics = "shipping.events", groupId = "order-service")
    @Transactional
    public void onShippingEvent(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        if (event instanceof ShippingScheduledEvent scheduled) {
            update(scheduled.orderId(), "ShippingScheduledEvent", order -> {
                if (order.advanceTo(OrderStatus.SHIPPING_SCHEDULED)) {
                    log.info("Order {} shipping scheduled, tracking {}",
                            order.getId(), scheduled.trackingNumber());
                }
            });
        } else {
            log.warn("Received unknown shipping event type: {}", event == null ? "null" : event.getClass());
        }
    }

    private void update(UUID orderId, String eventName, Consumer<Order> mutation) {
        orderRepository.findById(orderId).ifPresentOrElse(order -> {
            mutation.accept(order);
            orderRepository.save(order);
        }, () -> log.warn("Received {} for unknown order {}", eventName, orderId));
    }
}
