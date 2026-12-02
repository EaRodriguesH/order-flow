package com.earhickenbick.orderflow.orders.messaging;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.orders.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class OrderSagaListener {

    private final OrderService orderService;
    private final ObjectMapper objectMapper;

    public OrderSagaListener(OrderService orderService, ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_APPROVED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentApproved(ConsumerRecord<String, String> record) {
        PaymentApprovedEvent event = readJson(record.value(), PaymentApprovedEvent.class);
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentApprovedEvent missing required fields");
        }
        withCorrelation(extractCorrelationId(record, event.correlationId()),
                () -> orderService.handlePaymentApproved(event.eventId(), event.orderId()));
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentFailed(ConsumerRecord<String, String> record) {
        PaymentFailedEvent event = readJson(record.value(), PaymentFailedEvent.class);
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentFailedEvent missing required fields");
        }
        withCorrelation(extractCorrelationId(record, event.correlationId()),
                () -> orderService.handleOrderCancellation(
                        event.eventId(),
                        EventTypes.PAYMENT_FAILED,
                        event.orderId(),
                        event.reason()
                ));
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_RESERVATION_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryReservationFailed(ConsumerRecord<String, String> record) {
        InventoryReservationFailedEvent event = readJson(record.value(), InventoryReservationFailedEvent.class);
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("InventoryReservationFailedEvent missing required fields");
        }
        withCorrelation(extractCorrelationId(record, event.correlationId()),
                () -> orderService.handleOrderCancellation(
                        event.eventId(),
                        EventTypes.INVENTORY_RESERVATION_FAILED,
                        event.orderId(),
                        event.reason()
                ));
    }

    private <T> T readJson(String payload, Class<T> type) {
        try {
            return objectMapper.readValue(payload, type);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed event payload for " + type.getSimpleName(), ex);
        }
    }

    private String extractCorrelationId(ConsumerRecord<String, String> record, String fallback) {
        Header header = record.headers().lastHeader(CorrelationHeaders.HEADER_NAME);
        if (header != null && header.value() != null) {
            return CorrelationHeaders.sanitizeOrGenerate(new String(header.value(), StandardCharsets.UTF_8));
        }
        return CorrelationHeaders.sanitizeOrGenerate(fallback);
    }

    private void withCorrelation(String correlationId, Runnable action) {
        MDC.put(CorrelationHeaders.MDC_KEY, correlationId);
        try {
            action.run();
        } finally {
            MDC.remove(CorrelationHeaders.MDC_KEY);
        }
    }
}
