package com.example.inventoryservice.config;

import com.example.inventoryservice.domain.StockItem;
import com.example.inventoryservice.repository.StockItemRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * There is no ordering/admin API yet, so stock has to come from somewhere - seed a few SKUs
 * on first boot. SKU-SCARCE only has 1 on hand on purpose: order 2 of it and you get the
 * InventoryReservationFailed compensation path without having to touch the DB by hand.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class StockSeeder implements ApplicationRunner {

    private final StockItemRepository stockItemRepository;

    @Override
    public void run(ApplicationArguments args) {
        if (stockItemRepository.count() > 0) {
            return;
        }
        stockItemRepository.saveAll(List.of(
                new StockItem("SKU-123", 100),
                new StockItem("SKU-456", 50),
                new StockItem("SKU-SCARCE", 1)));
        log.info("Seeded initial stock: SKU-123=100, SKU-456=50, SKU-SCARCE=1");
    }
}
