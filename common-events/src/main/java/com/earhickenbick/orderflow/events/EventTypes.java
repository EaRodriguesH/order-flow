package com.earhickenbick.orderflow.events;

public final class EventTypes {

    public static final String ORDER_CREATED = "OrderCreated";
    public static final String PAYMENT_APPROVED = "PaymentApproved";
    public static final String PAYMENT_FAILED = "PaymentFailed";
    public static final String PAYMENT_REFUNDED = "PaymentRefunded";
    public static final String INVENTORY_RESERVED = "InventoryReserved";
    public static final String INVENTORY_RELEASED = "InventoryReleased";
    public static final String INVENTORY_RESERVATION_FAILED = "InventoryReservationFailed";

    private EventTypes() {
    }
}
