package com.earhickenbick.orderflow.notification.messaging;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.InventoryReleasedEvent;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.events.PaymentRefundedEvent;
import com.earhickenbick.orderflow.notification.service.NotificationService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class NotificationListener {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    public NotificationListener(NotificationService notificationService, ObjectMapper objectMapper) {
        this.notificationService = notificationService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_APPROVED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentApproved(ConsumerRecord<String, String> record) {
        PaymentApprovedEvent event = readJson(record.value(), PaymentApprovedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> notificationService.recordPaymentApproved(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentFailed(ConsumerRecord<String, String> record) {
        PaymentFailedEvent event = readJson(record.value(), PaymentFailedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> notificationService.recordPaymentFailed(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_RELEASED, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryReleased(ConsumerRecord<String, String> record) {
        InventoryReleasedEvent event = readJson(record.value(), InventoryReleasedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> notificationService.recordInventoryReleased(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_RESERVATION_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryReservationFailed(ConsumerRecord<String, String> record) {
        InventoryReservationFailedEvent event = readJson(record.value(), InventoryReservationFailedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> notificationService.recordInventoryReservationFailed(event, correlationId));
    }

    @KafkaListener(topics = KafkaTopics.PAYMENTS_REFUNDED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentRefunded(ConsumerRecord<String, String> record) {
        PaymentRefundedEvent event = readJson(record.value(), PaymentRefundedEvent.class);
        String correlationId = extractCorrelationId(record, event.correlationId());
        withCorrelation(correlationId, () -> notificationService.recordPaymentRefunded(event, correlationId));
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
