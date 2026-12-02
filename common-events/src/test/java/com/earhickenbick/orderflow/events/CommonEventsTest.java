package com.earhickenbick.orderflow.events;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CommonEventsTest {

    @Test
    void sanitizesCorrelationIdAndStripsControlCharacters() {
        String sanitized = CorrelationHeaders.sanitizeOrGenerate("req-123\r\nINJECTED\u0000_ok");
        assertEquals("req-123INJECTED_ok", sanitized);
    }

    @Test
    void generatesCorrelationIdWhenBlankOrInvalid() {
        String generated = CorrelationHeaders.sanitizeOrGenerate("   \r\n  ");
        assertFalse(generated.isBlank());
    }

    @Test
    void buildsDltTopicName() {
        assertEquals("orders.created.dlt", KafkaTopics.dltOf(KafkaTopics.ORDERS_CREATED));
    }

    @Test
    void calculatesLineTotalAndDetectsOverflow() {
        OrderItemPayload item = new OrderItemPayload("SKU-KEYBOARD", 3, 15000L);
        assertEquals(45000L, item.lineTotalCents());

        OrderItemPayload overflowItem = new OrderItemPayload("SKU-KEYBOARD", 2, Long.MAX_VALUE);
        assertThrows(ArithmeticException.class, overflowItem::lineTotalCents);
    }

    @Test
    void generatesDeterministicEventIdsPerOrderAndType() {
        UUID orderId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID first = DeterministicEventIds.forOrder(orderId, EventTypes.PAYMENT_APPROVED);
        UUID second = DeterministicEventIds.forOrder(orderId, EventTypes.PAYMENT_APPROVED);
        UUID differentType = DeterministicEventIds.forOrder(orderId, EventTypes.PAYMENT_REFUNDED);

        assertEquals(first, second);
        assertNotEquals(first, differentType);
    }
}
