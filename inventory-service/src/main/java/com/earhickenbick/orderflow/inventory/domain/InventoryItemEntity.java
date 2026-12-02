package com.earhickenbick.orderflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;

@Entity
@Table(name = "inventory_items")
public class InventoryItemEntity {

    @Id
    @Column(name = "sku", length = 64)
    private String sku;

    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected InventoryItemEntity() {
    }

    public InventoryItemEntity(String sku, int availableQuantity, Instant now) {
        this.sku = sku;
        this.availableQuantity = availableQuantity;
        this.reservedQuantity = 0;
        this.updatedAt = now;
    }

    public boolean canReserve(int quantity) {
        return quantity > 0 && this.availableQuantity >= quantity;
    }

    public void reserve(int quantity, Instant now) {
        if (!canReserve(quantity)) {
            throw new IllegalStateException("Insufficient stock for SKU " + sku);
        }
        this.availableQuantity -= quantity;
        this.reservedQuantity += quantity;
        this.updatedAt = now;
    }

    public void confirm(int quantity, Instant now) {
        if (quantity <= 0 || this.reservedQuantity < quantity) {
            throw new IllegalStateException("Insufficient reserved stock to confirm for SKU " + sku);
        }
        this.reservedQuantity -= quantity;
        this.updatedAt = now;
    }

    public void release(int quantity, Instant now) {
        if (quantity <= 0 || this.reservedQuantity < quantity) {
            throw new IllegalStateException("Insufficient reserved stock to release for SKU " + sku);
        }
        this.reservedQuantity -= quantity;
        this.availableQuantity += quantity;
        this.updatedAt = now;
    }

    public void restock(int quantity, Instant now) {
        if (quantity < 0) {
            throw new IllegalArgumentException("Restock quantity must be non-negative");
        }
        this.availableQuantity = Math.addExact(this.availableQuantity, quantity);
        this.updatedAt = now;
    }

    public String getSku() {
        return sku;
    }

    public int getAvailableQuantity() {
        return availableQuantity;
    }

    public int getReservedQuantity() {
        return reservedQuantity;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
