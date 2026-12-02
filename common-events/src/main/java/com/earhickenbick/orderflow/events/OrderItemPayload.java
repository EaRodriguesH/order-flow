package com.earhickenbick.orderflow.events;

public record OrderItemPayload(
        String sku,
        int quantity,
        long unitPriceCents
) {
    public long lineTotalCents() {
        return Math.multiplyExact((long) quantity, unitPriceCents);
    }
}
