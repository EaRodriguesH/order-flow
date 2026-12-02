package com.earhickenbick.orderflow.inventory.repository;

import com.earhickenbick.orderflow.inventory.domain.InventoryItemEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface InventoryItemRepository extends JpaRepository<InventoryItemEntity, String> {
}
