package com.example.inventoryservice.service;

import com.example.inventoryservice.domain.Reservation;
import com.example.inventoryservice.domain.StockItem;
import com.example.inventoryservice.kafka.InventoryEventProducer;
import com.example.inventoryservice.kafka.event.InventoryReservationFailedEvent;
import com.example.inventoryservice.kafka.event.InventoryReservedEvent;
import com.example.inventoryservice.repository.ReservationRepository;
import com.example.inventoryservice.repository.StockItemRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final ReservationRepository reservationRepository;
    private final StockItemRepository stockItemRepository;
    private final InventoryEventProducer producer;

    /** The order line landed on order.events. Remember it, then see if we can act yet. */
    @Transactional
    public void onOrderLine(UUID orderId, String productSku, Integer quantity) {
        Reservation reservation = loadOrCreate(orderId);
        reservation.recordOrderLine(productSku, quantity);
        tryReserve(reservation);
        reservationRepository.save(reservation);
    }

    /** Payment cleared on payment.events. Mark it, then see if we can act yet. */
    @Transactional
    public void onPaymentConfirmed(UUID orderId) {
        Reservation reservation = loadOrCreate(orderId);
        reservation.recordPaymentConfirmed();
        tryReserve(reservation);
        reservationRepository.save(reservation);
    }

    /** Payment was declined upstream - close out the pending row, publish nothing. */
    @Transactional
    public void onPaymentFailed(UUID orderId, String reason) {
        Reservation reservation = loadOrCreate(orderId);
        reservation.markAbandoned("payment failed: " + reason);
        reservationRepository.save(reservation);
        log.info("Order {} abandoned in inventory - {}", orderId, reason);
    }

    /**
     * Runs only once both halves are in and we haven't already decided this order's fate.
     * The status check inside isReadyToReserve() is also what makes re-delivery of either
     * event harmless: a RESERVED/FAILED reservation is never reconsidered.
     *
     * Phase 0/1 note: this publishes inside the DB transaction, so it carries the same
     * dual-write gap as OrderService.createOrder. Phase 2's outbox fixes it everywhere.
     */
    private void tryReserve(Reservation reservation) {
        if (!reservation.isReadyToReserve()) {
            return;
        }

        UUID orderId = reservation.getOrderId();
        String sku = reservation.getProductSku();
        int quantity = reservation.getQuantity();

        StockItem item = stockItemRepository.findById(sku).orElse(null);
        if (item == null) {
            fail(reservation, "unknown sku " + sku);
            return;
        }
        if (!item.reserve(quantity)) {
            fail(reservation, "insufficient stock for " + sku
                    + ": requested " + quantity + ", available " + item.getAvailableQuantity());
            return;
        }

        stockItemRepository.save(item);
        reservation.markReserved();
        log.info("Reserved {} x {} for order {} ({} left)", quantity, sku, orderId, item.getAvailableQuantity());
        producer.publishReserved(InventoryReservedEvent.from(orderId, sku, quantity));
    }

    private void fail(Reservation reservation, String reason) {
        reservation.markFailed(reason);
        log.warn("Reservation failed for order {} - {}", reservation.getOrderId(), reason);
        producer.publishReservationFailed(InventoryReservationFailedEvent.from(
                reservation.getOrderId(), reservation.getProductSku(), reservation.getQuantity(), reason));
    }

    private Reservation loadOrCreate(UUID orderId) {
        return reservationRepository.findByOrderId(orderId).orElseGet(() -> new Reservation(orderId));
    }
}
