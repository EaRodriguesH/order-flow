package com.earhickenbick.orderflow.notification.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "notifications")
public class NotificationEntity {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(name = "notification_type", nullable = false, length = 48)
    private String notificationType;

    @Column(name = "recipient", nullable = false, length = 120)
    private String recipient;

    @Column(name = "message", nullable = false, length = 500)
    private String message;

    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected NotificationEntity() {
    }

    public NotificationEntity(
            UUID id,
            UUID orderId,
            String eventId,
            String notificationType,
            String recipient,
            String message,
            String correlationId,
            Instant createdAt
    ) {
        this.id = id;
        this.orderId = orderId;
        this.eventId = eventId;
        this.notificationType = notificationType;
        this.recipient = recipient;
        this.message = message != null && message.length() > 500 ? message.substring(0, 500) : message;
        this.correlationId = correlationId;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public String getEventId() {
        return eventId;
    }

    public String getNotificationType() {
        return notificationType;
    }

    public String getRecipient() {
        return recipient;
    }

    public String getMessage() {
        return message;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
