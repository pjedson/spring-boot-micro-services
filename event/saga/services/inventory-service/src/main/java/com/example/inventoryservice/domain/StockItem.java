package com.example.inventoryservice.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/** On-hand stock for one SKU. This service is the only writer of this table. */
@Entity
@Table(name = "stock_items")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class StockItem {

    @Id
    private String sku;

    @Column(nullable = false)
    private Integer availableQuantity;

    @Column(nullable = false)
    private Integer reservedQuantity;

    /**
     * Optimistic lock. Two partitions (or a future scaled-up consumer) can touch the same
     * SKU concurrently even though each order is ordered within its own partition - SKUs
     * are not the partition key, orderIds are.
     */
    @Version
    private Long version;

    public StockItem(String sku, Integer availableQuantity) {
        this(sku, availableQuantity, 0, null);
    }

    /** Moves quantity from available to reserved. Returns false if there isn't enough. */
    public boolean reserve(int quantity) {
        if (availableQuantity < quantity) {
            return false;
        }
        availableQuantity -= quantity;
        reservedQuantity += quantity;
        return true;
    }
}
