package com.earhickenbick.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record InventoryReservedEvent(
        UUID eventId,
        UUID orderId,
        UUID reservationId,
        String correlationId,
        Instant occurredAt
) {
}
