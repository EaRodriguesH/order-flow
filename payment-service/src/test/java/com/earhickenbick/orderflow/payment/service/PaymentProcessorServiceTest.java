package com.earhickenbick.orderflow.payment.service;

import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.OrderItemPayload;
import com.earhickenbick.orderflow.payment.domain.PaymentEntity;
import com.earhickenbick.orderflow.payment.domain.PaymentStatus;
import com.earhickenbick.orderflow.payment.repository.PaymentRepository;
import com.earhickenbick.orderflow.payment.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentProcessorServiceTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private PaymentProcessorService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        service = new PaymentProcessorService(
                paymentRepository,
                processedEventRepository,
                kafkaTemplate,
                objectMapper,
                new SimpleMeterRegistry(),
                Clock.fixed(Instant.parse("2026-12-02T12:00:00Z"), ZoneOffset.UTC),
                100_000L
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void approvesValidPayment() {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "cust-ok",
                List.of(new OrderItemPayload("SKU-KEYBOARD", 1, 15000L)),
                15000L,
                "corr-1",
                Instant.now()
        );
        when(processedEventRepository.existsById(event.eventId().toString())).thenReturn(false);
        when(paymentRepository.findByOrderId(event.orderId())).thenReturn(Optional.empty());
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        service.processOrderCreated(event, "corr-1");

        ArgumentCaptor<PaymentEntity> captor = ArgumentCaptor.forClass(PaymentEntity.class);
        verify(paymentRepository).save(captor.capture());
        assertEquals(PaymentStatus.APPROVED, captor.getValue().getStatus());
    }

    @Test
    @SuppressWarnings("unchecked")
    void declinesPaymentWhenAmountExceedsLimit() {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "cust-big",
                List.of(new OrderItemPayload("SKU-MONITOR", 2, 75000L)),
                150000L,
                "corr-2",
                Instant.now()
        );
        when(processedEventRepository.existsById(event.eventId().toString())).thenReturn(false);
        when(paymentRepository.findByOrderId(event.orderId())).thenReturn(Optional.empty());
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        service.processOrderCreated(event, "corr-2");

        ArgumentCaptor<PaymentEntity> captor = ArgumentCaptor.forClass(PaymentEntity.class);
        verify(paymentRepository).save(captor.capture());
        assertEquals(PaymentStatus.FAILED, captor.getValue().getStatus());
        assertEquals("AMOUNT_LIMIT_EXCEEDED", captor.getValue().getFailureReason());
    }

    @Test
    void skipsDuplicateEventId() {
        UUID eventId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                eventId,
                UUID.randomUUID(),
                "cust-dup",
                List.of(new OrderItemPayload("SKU-MOUSE", 1, 5000L)),
                5000L,
                "corr-dup",
                Instant.now()
        );
        when(processedEventRepository.existsById(eventId.toString())).thenReturn(true);

        service.processOrderCreated(event, "corr-dup");

        verify(paymentRepository, never()).save(any());
        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
    }

    @Test
    void throwsTransientExceptionForErrorCustomer() {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "error-gateway",
                List.of(new OrderItemPayload("SKU-MOUSE", 1, 5000L)),
                5000L,
                "corr-err",
                Instant.now()
        );
        when(processedEventRepository.existsById(event.eventId().toString())).thenReturn(false);
        when(paymentRepository.findByOrderId(event.orderId())).thenReturn(Optional.empty());

        assertThrows(TransientPaymentException.class, () -> service.processOrderCreated(event, "corr-err"));
    }
}
