package com.earhickenbick.orderflow.inventory.messaging;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class InventorySagaListener {

    private final InventoryService inventoryService;
    private final ObjectMapper objectMapper;

    public InventorySagaListener(InventoryService inventoryService, ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.ORDERS_CREATED, groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderCreated(ConsumerRecord<String, String> record) {
        OrderCreatedEvent event = readJson(record.value(), OrderCreatedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> inventoryService.handleOrderCreated(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_APPROVED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentApproved(ConsumerRecord<String, String> record) {
        PaymentApprovedEvent event = readJson(record.value(), PaymentApprovedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> inventoryService.handlePaymentApproved(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentFailed(ConsumerRecord<String, String> record) {
        PaymentFailedEvent event = readJson(record.value(), PaymentFailedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> inventoryService.handlePaymentFailed(event, correlationId));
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
