package com.earhickenbick.orderflow.payment.service;

public class TransientPaymentException extends RuntimeException {
    public TransientPaymentException(String message) {
        super(message);
    }
}
