package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentRefundedEvent(
        UUID eventId,
        UUID orderId,
        UUID paymentId,
        String customerId,
        long amountCents,
        String reason,
        String correlationId,
        Instant occurredAt
) {
}
