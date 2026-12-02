package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentApprovedEvent(
        UUID eventId,
        UUID orderId,
        UUID paymentId,
        String customerId,
        long amountCents,
        String correlationId,
        Instant occurredAt
) {
}
