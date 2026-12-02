package com.earhickenbick.orderflow.orders.repository;

import com.earhickenbick.orderflow.orders.domain.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {
}
