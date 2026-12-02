package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        List<OrderItemPayload> items,
        long totalAmountCents,
        String correlationId,
        Instant occurredAt
) {
}
