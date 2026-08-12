package com.example.inventoryservice.controller;

import com.example.inventoryservice.domain.Reservation;
import com.example.inventoryservice.domain.StockItem;
import com.example.inventoryservice.repository.ReservationRepository;
import com.example.inventoryservice.repository.StockItemRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

/** Read-only, purely so you can watch stock move while events flow. */
@RestController
@RequiredArgsConstructor
public class InventoryController {

    private final StockItemRepository stockItemRepository;
    private final ReservationRepository reservationRepository;

    @GetMapping("/stock")
    public List<StockItem> stock() {
        return stockItemRepository.findAll();
    }

    @GetMapping("/reservations/{orderId}")
    public ResponseEntity<Reservation> reservation(@PathVariable UUID orderId) {
        return reservationRepository.findByOrderId(orderId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
