package com.earhickenbick.orderflow.events;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class DeterministicEventIds {

    private DeterministicEventIds() {
    }

    public static UUID forOrder(UUID orderId, String eventType) {
        if (orderId == null || eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("orderId and eventType are required");
        }
        String seed = orderId + ":" + eventType;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }
}
