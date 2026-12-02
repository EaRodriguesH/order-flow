package com.earhickenbick.orderflow.notification.repository;

import com.earhickenbick.orderflow.notification.domain.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {
}
