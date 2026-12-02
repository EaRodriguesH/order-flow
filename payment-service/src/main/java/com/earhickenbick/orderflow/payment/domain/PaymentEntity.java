package com.earhickenbick.orderflow.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments")
public class PaymentEntity {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    @Column(name = "customer_id", nullable = false, length = 120)
    private String customerId;

    @Column(name = "amount_cents", nullable = false)
    private long amountCents;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private PaymentStatus status;

    @Column(name = "failure_reason", length = 255)
    private String failureReason;

    @Column(name = "refund_reason", length = 255)
    private String refundReason;

    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected PaymentEntity() {
    }

    public PaymentEntity(
            UUID id,
            UUID orderId,
            String customerId,
            long amountCents,
            PaymentStatus status,
            String failureReason,
            String correlationId,
            Instant createdAt
    ) {
        this.id = id;
        this.orderId = orderId;
        this.customerId = customerId;
        this.amountCents = amountCents;
        this.status = status;
        this.failureReason = failureReason;
        this.correlationId = correlationId;
        this.createdAt = createdAt;
    }

    public static PaymentEntity cancelledBeforePayment(
            UUID id,
            UUID orderId,
            String reason,
            String correlationId,
            Instant createdAt
    ) {
        PaymentEntity entity = new PaymentEntity(
                id,
                orderId,
                "unknown",
                0L,
                PaymentStatus.CANCELLED_BEFORE_PAYMENT,
                null,
                correlationId,
                createdAt
        );
        entity.refundReason = reason != null && reason.length() > 255 ? reason.substring(0, 255) : reason;
        return entity;
    }

    public boolean markRefunded(String reason) {
        if (this.status != PaymentStatus.APPROVED) {
            return false;
        }
        this.status = PaymentStatus.REFUNDED;
        this.refundReason = reason != null && reason.length() > 255 ? reason.substring(0, 255) : reason;
        return true;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public long getAmountCents() {
        return amountCents;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public String getRefundReason() {
        return refundReason;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
