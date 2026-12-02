package com.earhickenbick.orderflow.inventory.repository;

import com.earhickenbick.orderflow.inventory.domain.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {
}
