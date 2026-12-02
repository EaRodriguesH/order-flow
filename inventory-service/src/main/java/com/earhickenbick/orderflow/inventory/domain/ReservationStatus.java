package com.earhickenbick.orderflow.inventory.domain;

public enum ReservationStatus {
    RESERVED,
    CONFIRMED,
    RELEASED,
    FAILED,
    CANCELLED_BEFORE_RESERVATION
}
