package com.earhickenbick.orderflow.payment.domain;

public enum PaymentStatus {
    APPROVED,
    FAILED,
    REFUNDED,
    CANCELLED_BEFORE_PAYMENT
}
