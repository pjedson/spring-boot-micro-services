package com.example.shippingservice.service;

import com.example.shippingservice.domain.Shipment;
import com.example.shippingservice.kafka.ShippingEventProducer;
import com.example.shippingservice.kafka.event.ShippingScheduledEvent;
import com.example.shippingservice.repository.ShipmentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class ShippingService {

    private final ShipmentRepository shipmentRepository;
    private final ShippingEventProducer producer;

    /**
     * Phase 1 note: existsByOrderId is the same minimal idempotency guard payment-service
     * uses, and it has the same race under concurrent re-delivery. The unique constraint on
     * shipments.order_id is what actually stops a double-booking; Phase 2 replaces both with
     * a proper processed-events table.
     */
    @Transactional
    public void scheduleShipment(UUID orderId, String productSku, Integer quantity) {
        if (shipmentRepository.existsByOrderId(orderId)) {
            log.info("Order {} already has a shipment, skipping (duplicate delivery)", orderId);
            return;
        }

        Shipment shipment = shipmentRepository.save(Shipment.schedule(orderId, productSku, quantity));
        log.info("Scheduled shipment {} for order {} via {}, ETA {}",
                shipment.getTrackingNumber(), orderId, shipment.getCarrier(), shipment.getEstimatedDelivery());

        producer.publishScheduled(ShippingScheduledEvent.from(
                orderId, shipment.getTrackingNumber(), shipment.getCarrier(), shipment.getEstimatedDelivery()));
    }
}
