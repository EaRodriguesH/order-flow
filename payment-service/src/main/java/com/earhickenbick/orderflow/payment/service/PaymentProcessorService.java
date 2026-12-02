package com.earhickenbick.orderflow.payment.service;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.DeterministicEventIds;
import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.events.PaymentRefundedEvent;
import com.earhickenbick.orderflow.payment.domain.PaymentEntity;
import com.earhickenbick.orderflow.payment.domain.PaymentStatus;
import com.earhickenbick.orderflow.payment.domain.ProcessedEventEntity;
import com.earhickenbick.orderflow.payment.repository.PaymentRepository;
import com.earhickenbick.orderflow.payment.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class PaymentProcessorService {

    private static final Logger log = LoggerFactory.getLogger(PaymentProcessorService.class);

    private final PaymentRepository paymentRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final Clock clock;
    private final long maxApprovalAmountCents;

    public PaymentProcessorService(
            PaymentRepository paymentRepository,
            ProcessedEventRepository processedEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            Clock clock,
            @Value("${orderflow.payment.max-approval-amount-cents:100000}") long maxApprovalAmountCents
    ) {
        this.paymentRepository = paymentRepository;
        this.processedEventRepository = processedEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
        this.maxApprovalAmountCents = maxApprovalAmountCents;
    }

    @Transactional
    public void processOrderCreated(OrderCreatedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null || event.customerId() == null) {
            throw new IllegalArgumentException("OrderCreatedEvent missing required fields");
        }
        if (event.totalAmountCents() <= 0) {
            throw new IllegalArgumentException("OrderCreatedEvent totalAmountCents must be positive");
        }

        if (!recordProcessedEvent(event.eventId(), EventTypes.ORDER_CREATED)) {
            return;
        }
        Optional<PaymentEntity> existingPayment = paymentRepository.findByOrderId(event.orderId());
        if (existingPayment.isPresent()) {
            if (existingPayment.get().getStatus() == PaymentStatus.CANCELLED_BEFORE_PAYMENT) {
                log.info("Skipping payment for orderId={} already cancelled before payment due to inventory failure",
                        event.orderId());
                return;
            }
            meterRegistry.counter("orderflow.events.duplicate", "service", "payment-service").increment();
            log.info("Payment already recorded for orderId={}, skipping", event.orderId());
            return;
        }

        if (event.customerId().startsWith("error-")) {
            throw new TransientPaymentException("Simulated payment gateway timeout for customer " + event.customerId());
        }

        Instant now = clock.instant();
        UUID paymentId = UUID.randomUUID();
        String failureReason = evaluateFailureReason(event);
        PaymentStatus status = failureReason == null ? PaymentStatus.APPROVED : PaymentStatus.FAILED;

        PaymentEntity payment = new PaymentEntity(
                paymentId,
                event.orderId(),
                event.customerId(),
                event.totalAmountCents(),
                status,
                failureReason,
                correlationId,
                now
        );
        paymentRepository.save(payment);

        if (status == PaymentStatus.APPROVED) {
            PaymentApprovedEvent approved = new PaymentApprovedEvent(
                    DeterministicEventIds.forOrder(event.orderId(), EventTypes.PAYMENT_APPROVED),
                    event.orderId(),
                    paymentId,
                    event.customerId(),
                    event.totalAmountCents(),
                    correlationId,
                    now
            );
            publishEvent(KafkaTopics.PAYMENTS_APPROVED, event.orderId().toString(), approved, correlationId);
            meterRegistry.counter("orderflow.payments.approved").increment();
            log.info("Payment APPROVED paymentId={} orderId={} amountCents={}",
                    paymentId, event.orderId(), event.totalAmountCents());
        } else {
            PaymentFailedEvent failed = new PaymentFailedEvent(
                    DeterministicEventIds.forOrder(event.orderId(), EventTypes.PAYMENT_FAILED),
                    event.orderId(),
                    paymentId,
                    event.customerId(),
                    event.totalAmountCents(),
                    failureReason,
                    correlationId,
                    now
            );
            publishEvent(KafkaTopics.PAYMENTS_FAILED, event.orderId().toString(), failed, correlationId);
            meterRegistry.counter("orderflow.payments.failed").increment();
            log.info("Payment FAILED paymentId={} orderId={} reason={}",
                    paymentId, event.orderId(), failureReason);
        }
    }

    @Transactional
    public void handleInventoryReservationFailed(InventoryReservationFailedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("InventoryReservationFailedEvent missing required fields");
        }
        if (!recordProcessedEvent(event.eventId(), EventTypes.INVENTORY_RESERVATION_FAILED)) {
            return;
        }

        Optional<PaymentEntity> paymentOpt = paymentRepository.findByOrderId(event.orderId());
        if (paymentOpt.isEmpty()) {
            PaymentEntity marker = PaymentEntity.cancelledBeforePayment(
                    UUID.randomUUID(),
                    event.orderId(),
                    event.reason(),
                    correlationId,
                    clock.instant()
            );
            paymentRepository.save(marker);
            log.info("Recorded out-of-order cancellation before payment for orderId={} reason={}",
                    event.orderId(), event.reason());
            return;
        }

        PaymentEntity payment = paymentOpt.get();
        if (!payment.markRefunded(event.reason())) {
            log.info("Skipping refund for orderId={} in payment status={}", event.orderId(), payment.getStatus());
            return;
        }

        paymentRepository.save(payment);
        PaymentRefundedEvent refunded = new PaymentRefundedEvent(
                DeterministicEventIds.forOrder(event.orderId(), EventTypes.PAYMENT_REFUNDED),
                event.orderId(),
                payment.getId(),
                payment.getCustomerId(),
                payment.getAmountCents(),
                event.reason(),
                correlationId,
                clock.instant()
        );
        publishEvent(KafkaTopics.PAYMENTS_REFUNDED, event.orderId().toString(), refunded, correlationId);
        meterRegistry.counter("orderflow.payments.refunded").increment();
        log.info("Payment REFUNDED paymentId={} orderId={} reason={}",
                payment.getId(), event.orderId(), event.reason());
    }

    @Transactional(readOnly = true)
    public Optional<PaymentEntity> findByOrderId(UUID orderId) {
        return paymentRepository.findByOrderId(orderId);
    }

    private String evaluateFailureReason(OrderCreatedEvent event) {
        if (event.customerId().startsWith("decline-")) {
            return "PAYMENT_DECLINED";
        }
        if (event.totalAmountCents() > maxApprovalAmountCents) {
            return "AMOUNT_LIMIT_EXCEEDED";
        }
        return null;
    }

    private boolean recordProcessedEvent(UUID eventId, String eventType) {
        String id = eventId.toString();
        if (processedEventRepository.existsById(id)) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "payment-service").increment();
            log.info("Duplicate {} event ignored eventId={}", eventType, id);
            return false;
        }
        try {
            processedEventRepository.saveAndFlush(
                    new ProcessedEventEntity(id, eventType, clock.instant())
            );
            return true;
        } catch (DataIntegrityViolationException ex) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "payment-service").increment();
            log.info("Concurrent duplicate {} event ignored eventId={}", eventType, id);
            return false;
        }
    }

    private void publishEvent(String topic, String key, Object payloadObj, String correlationId) {
        try {
            String json = objectMapper.writeValueAsString(payloadObj);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
            record.headers().add(CorrelationHeaders.HEADER_NAME, correlationId.getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize payment event", ex);
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new TransientPaymentException("Failed to publish payment event to Kafka: " + ex.getMessage());
        }
    }
}
