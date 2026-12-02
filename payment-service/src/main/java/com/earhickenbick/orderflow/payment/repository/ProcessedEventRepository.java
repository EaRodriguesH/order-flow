package com.earhickenbick.orderflow.payment.repository;

import com.earhickenbick.orderflow.payment.domain.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {
}
