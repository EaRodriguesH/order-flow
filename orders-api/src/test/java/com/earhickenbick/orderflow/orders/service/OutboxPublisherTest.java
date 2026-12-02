package com.earhickenbick.orderflow.orders.service;

import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.orders.domain.OutboxEventEntity;
import com.earhickenbick.orderflow.orders.domain.OutboxStatus;
import com.earhickenbick.orderflow.orders.repository.OutboxEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private SimpleMeterRegistry meterRegistry;
    private Clock fixedClock;
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        fixedClock = Clock.fixed(Instant.parse("2026-12-02T12:00:00Z"), ZoneOffset.UTC);
        publisher = new OutboxPublisher(
                outboxEventRepository,
                kafkaTemplate,
                meterRegistry,
                fixedClock,
                10,
                2,
                500L,
                2000L
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void marksOutboxEventPublishedWhenKafkaSendSucceeds() {
        OutboxEventEntity event = new OutboxEventEntity(
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                EventTypes.ORDER_CREATED,
                KafkaTopics.ORDERS_CREATED,
                "{\"ok\":true}",
                "corr-1",
                fixedClock.instant()
        );
        when(outboxEventRepository.findByStatusAndNextAttemptAtLessThanEqualOrderByCreatedAtAsc(
                eq(OutboxStatus.PENDING), any(Instant.class), any(Pageable.class)))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        int published = publisher.publishPendingEvents();

        assertEquals(1, published);
        assertEquals(OutboxStatus.PUBLISHED, event.getStatus());
        assertNotNull(event.getPublishedAt());
        verify(outboxEventRepository).save(event);
    }

    @Test
    @SuppressWarnings("unchecked")
    void schedulesBackoffAndMarksFailedAfterMaxAttempts() {
        OutboxEventEntity event = new OutboxEventEntity(
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                EventTypes.ORDER_CREATED,
                KafkaTopics.ORDERS_CREATED,
                "{\"ok\":true}",
                "corr-2",
                fixedClock.instant()
        );
        when(outboxEventRepository.findByStatusAndNextAttemptAtLessThanEqualOrderByCreatedAtAsc(
                eq(OutboxStatus.PENDING), any(Instant.class), any(Pageable.class)))
                .thenReturn(List.of(event));
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker down"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        publisher.publishPendingEvents();
        assertEquals(OutboxStatus.PENDING, event.getStatus());
        assertEquals(1, event.getAttempts());
        assertEquals(fixedClock.instant().plusMillis(500L), event.getNextAttemptAt());

        publisher.publishPendingEvents();
        assertEquals(OutboxStatus.FAILED, event.getStatus());
        assertEquals(2, event.getAttempts());
        assertNotNull(event.getLastError());
    }
}
