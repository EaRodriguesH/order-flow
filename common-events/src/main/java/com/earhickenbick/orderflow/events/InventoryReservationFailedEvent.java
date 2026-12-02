package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record InventoryReservationFailedEvent(
        UUID eventId,
        UUID orderId,
        String sku,
        String reason,
        String correlationId,
        Instant occurredAt
) {
}
