package com.earhickenbick.orderflow.notification.api;

import com.earhickenbick.orderflow.notification.domain.NotificationEntity;
import com.earhickenbick.orderflow.notification.service.NotificationService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/notifications")
public class NotificationController {

    private final NotificationService notificationService;

    public NotificationController(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    public record NotificationResponse(
            UUID id,
            UUID orderId,
            String eventId,
            String notificationType,
            String recipient,
            String message,
            String correlationId,
            Instant createdAt
    ) {
        static NotificationResponse from(NotificationEntity entity) {
            return new NotificationResponse(
                    entity.getId(),
                    entity.getOrderId(),
                    entity.getEventId(),
                    entity.getNotificationType(),
                    entity.getRecipient(),
                    entity.getMessage(),
                    entity.getCorrelationId(),
                    entity.getCreatedAt()
            );
        }
    }

    @GetMapping
    public List<NotificationResponse> listAll() {
        return notificationService.listAll().stream()
                .map(NotificationResponse::from)
                .toList();
    }

    @GetMapping("/order/{orderId}")
    public List<NotificationResponse> findByOrderId(@PathVariable UUID orderId) {
        return notificationService.findByOrderId(orderId).stream()
                .map(NotificationResponse::from)
                .toList();
    }
}
