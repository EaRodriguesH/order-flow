package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record InventoryReleasedEvent(
        UUID eventId,
        UUID orderId,
        UUID reservationId,
        String reason,
        String correlationId,
        Instant occurredAt
) {
}
