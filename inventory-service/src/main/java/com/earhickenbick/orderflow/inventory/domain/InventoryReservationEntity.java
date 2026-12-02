package com.earhickenbick.orderflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inventory_reservations")
public class InventoryReservationEntity {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 48)
    private ReservationStatus status;

    @Column(name = "items_json", nullable = false, columnDefinition = "TEXT")
    private String itemsJson;

    @Column(name = "reason", length = 255)
    private String reason;

    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected InventoryReservationEntity() {
    }

    public InventoryReservationEntity(
            UUID id,
            UUID orderId,
            ReservationStatus status,
            String itemsJson,
            String reason,
            String correlationId,
            Instant now
    ) {
        this.id = id;
        this.orderId = orderId;
        this.status = status;
        this.itemsJson = itemsJson;
        this.reason = reason;
        this.correlationId = correlationId;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public void markConfirmed(Instant now) {
        this.status = ReservationStatus.CONFIRMED;
        this.updatedAt = now;
    }

    public void markReleased(String reason, Instant now) {
        this.status = ReservationStatus.RELEASED;
        this.reason = reason != null && reason.length() > 255 ? reason.substring(0, 255) : reason;
        this.updatedAt = now;
    }

    public void updateFromPreApproved(ReservationStatus newStatus, String itemsJson, String reason, Instant now) {
        this.status = newStatus;
        this.itemsJson = itemsJson;
        this.reason = reason != null && reason.length() > 255 ? reason.substring(0, 255) : reason;
        this.updatedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public String getItemsJson() {
        return itemsJson;
    }

    public String getReason() {
        return reason;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
