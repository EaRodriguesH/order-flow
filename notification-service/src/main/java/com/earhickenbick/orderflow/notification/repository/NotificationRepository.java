package com.earhickenbick.orderflow.notification.repository;

import com.earhickenbick.orderflow.notification.domain.NotificationEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface NotificationRepository extends JpaRepository<NotificationEntity, UUID> {

    List<NotificationEntity> findByOrderIdOrderByCreatedAtAsc(UUID orderId);
}
