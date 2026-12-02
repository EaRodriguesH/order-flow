package com.earhickenbick.orderflow.inventory.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InventoryItemEntityTest {

    @Test
    void reservesConfirmsAndReleasesStockAccurately() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        InventoryItemEntity item = new InventoryItemEntity("SKU-TEST", 10, now);

        item.reserve(4, now);
        assertEquals(6, item.getAvailableQuantity());
        assertEquals(4, item.getReservedQuantity());

        item.release(2, now);
        assertEquals(8, item.getAvailableQuantity());
        assertEquals(2, item.getReservedQuantity());

        item.confirm(2, now);
        assertEquals(8, item.getAvailableQuantity());
        assertEquals(0, item.getReservedQuantity());
    }

    @Test
    void throwsWhenReservingMoreThanAvailable() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        InventoryItemEntity item = new InventoryItemEntity("SKU-TEST", 2, now);

        assertThrows(IllegalStateException.class, () -> item.reserve(3, now));
    }
}
