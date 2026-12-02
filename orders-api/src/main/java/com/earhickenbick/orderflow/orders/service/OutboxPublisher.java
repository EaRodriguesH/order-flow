package com.earhickenbick.orderflow.orders.service;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.orders.domain.OutboxEventEntity;
import com.earhickenbick.orderflow.orders.domain.OutboxStatus;
import com.earhickenbick.orderflow.orders.repository.OutboxEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final MeterRegistry meterRegistry;
    private final Clock clock;
    private final int batchSize;
    private final int maxAttempts;
    private final long baseBackoffMs;
    private final long sendTimeoutMs;

    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry meterRegistry,
            Clock clock,
            @Value("${orderflow.outbox.batch-size:50}") int batchSize,
            @Value("${orderflow.outbox.max-attempts:5}") int maxAttempts,
            @Value("${orderflow.outbox.base-backoff-ms:1000}") long baseBackoffMs,
            @Value("${orderflow.outbox.send-timeout-ms:5000}") long sendTimeoutMs
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.baseBackoffMs = baseBackoffMs;
        this.sendTimeoutMs = sendTimeoutMs;
    }

    @Scheduled(
            fixedDelayString = "${orderflow.outbox.poll-interval-ms:1000}",
            initialDelayString = "${orderflow.outbox.initial-delay-ms:1000}"
    )
    public int publishPendingEvents() {
        Instant now = clock.instant();
        List<OutboxEventEntity> pending = outboxEventRepository
                .findByStatusAndNextAttemptAtLessThanEqualOrderByCreatedAtAsc(
                        OutboxStatus.PENDING,
                        now,
                        PageRequest.of(0, batchSize)
                );

        int publishedCount = 0;
        for (OutboxEventEntity event : pending) {
            MDC.put(CorrelationHeaders.MDC_KEY, event.getCorrelationId());
            try {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        event.getTopic(),
                        event.getAggregateId(),
                        event.getPayload()
                );
                record.headers().add(
                        CorrelationHeaders.HEADER_NAME,
                        event.getCorrelationId().getBytes(StandardCharsets.UTF_8)
                );
                kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                event.markPublished(clock.instant());
                outboxEventRepository.save(event);
                meterRegistry.counter("orderflow.outbox.published").increment();
                publishedCount++;
                log.info("Published outbox eventId={} topic={} aggregateId={}",
                        event.getId(), event.getTopic(), event.getAggregateId());
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                event.recordFailure(ex.getMessage(), maxAttempts, baseBackoffMs, clock.instant());
                outboxEventRepository.save(event);
                meterRegistry.counter("orderflow.outbox.failed").increment();
                log.warn("Failed to publish outbox eventId={} attempt={}/{} status={}",
                        event.getId(), event.getAttempts(), maxAttempts, event.getStatus(), ex);
            } finally {
                MDC.remove(CorrelationHeaders.MDC_KEY);
            }
        }
        return publishedCount;
    }
}
