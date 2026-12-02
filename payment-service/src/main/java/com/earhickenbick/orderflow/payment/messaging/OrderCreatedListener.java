package com.earhickenbick.orderflow.payment.messaging;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.payment.service.PaymentProcessorService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class OrderCreatedListener {

    private final PaymentProcessorService paymentProcessorService;
    private final ObjectMapper objectMapper;

    public OrderCreatedListener(PaymentProcessorService paymentProcessorService, ObjectMapper objectMapper) {
        this.paymentProcessorService = paymentProcessorService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.ORDERS_CREATED, groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderCreated(ConsumerRecord<String, String> record) {
        OrderCreatedEvent event = readJson(record.value(), OrderCreatedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        MDC.put(CorrelationHeaders.MDC_KEY, correlationId);
        try {
            paymentProcessorService.processOrderCreated(event, correlationId);
        } finally {
            MDC.remove(CorrelationHeaders.MDC_KEY);
        }
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_RESERVATION_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryReservationFailed(ConsumerRecord<String, String> record) {
        InventoryReservationFailedEvent event = readJson(record.value(), InventoryReservationFailedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        MDC.put(CorrelationHeaders.MDC_KEY, correlationId);
        try {
            paymentProcessorService.handleInventoryReservationFailed(event, correlationId);
        } finally {
            MDC.remove(CorrelationHeaders.MDC_KEY);
        }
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
}
