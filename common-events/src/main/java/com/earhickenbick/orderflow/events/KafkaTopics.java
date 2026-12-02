package com.earhickenbick.orderflow.events;

public final class KafkaTopics {

    public static final String ORDERS_CREATED = "orders.created";
    public static final String PAYMENTS_APPROVED = "payments.approved";
    public static final String PAYMENTS_FAILED = "payments.failed";
    public static final String PAYMENTS_REFUNDED = "payments.refunded";
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_RELEASED = "inventory.released";
    public static final String INVENTORY_RESERVATION_FAILED = "inventory.reservation-failed";

    public static final String DLT_SUFFIX = ".dlt";

    private KafkaTopics() {
    }

    public static String dltOf(String topic) {
        return topic + DLT_SUFFIX;
    }
}
