package com.earhickenbick.orderflow.orders.service;

public class IdempotencyConflictException extends RuntimeException {
    public IdempotencyConflictException(String key) {
        super("Idempotency-Key already used with a different request payload: " + key);
    }
}
