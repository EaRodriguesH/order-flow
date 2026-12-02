package com.earhickenbick.orderflow.payment;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.OrderItemPayload;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.events.PaymentRefundedEvent;
import com.earhickenbick.orderflow.payment.domain.PaymentStatus;
import com.earhickenbick.orderflow.payment.repository.PaymentRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        KafkaTopics.ORDERS_CREATED,
        KafkaTopics.PAYMENTS_APPROVED,
        KafkaTopics.PAYMENTS_FAILED,
        KafkaTopics.PAYMENTS_REFUNDED,
        KafkaTopics.INVENTORY_RESERVATION_FAILED,
        "orders.created.dlt"
})
class PaymentServiceKafkaIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void processesOrderCreatedIdempotentlyAndPublishesPaymentApproved() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                eventId,
                orderId,
                "cust-approved",
                List.of(new OrderItemPayload("SKU-KEYBOARD", 1, 12000L)),
                12000L,
                "corr-pay-ok",
                Instant.now()
        );
        String payload = objectMapper.writeValueAsString(event);

        try (Consumer<String, String> consumer = createConsumer(KafkaTopics.PAYMENTS_APPROVED)) {
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(), payload, "corr-pay-ok");
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(), payload, "corr-pay-ok");

            ConsumerRecord<String, String> approvedRecord = awaitRecordForKey(
                    consumer, orderId.toString(), Duration.ofSeconds(10));
            PaymentApprovedEvent approved = objectMapper.readValue(approvedRecord.value(), PaymentApprovedEvent.class);
            assertEquals(orderId, approved.orderId());
            assertEquals("corr-pay-ok", approved.correlationId());
            assertEquals(12000L, approved.amountCents());

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                var saved = paymentRepository.findByOrderId(orderId).orElseThrow();
                assertEquals(PaymentStatus.APPROVED, saved.getStatus());
            });
        }
    }

    @Test
    void publishesPaymentFailedForDeclinedCustomer() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                orderId,
                "decline-card",
                List.of(new OrderItemPayload("SKU-MOUSE", 1, 5000L)),
                5000L,
                "corr-pay-fail",
                Instant.now()
        );

        try (Consumer<String, String> consumer = createConsumer(KafkaTopics.PAYMENTS_FAILED)) {
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(event), "corr-pay-fail");

            ConsumerRecord<String, String> failedRecord = KafkaTestUtils.getSingleRecord(
                    consumer, KafkaTopics.PAYMENTS_FAILED, Duration.ofSeconds(10));
            PaymentFailedEvent failed = objectMapper.readValue(failedRecord.value(), PaymentFailedEvent.class);
            assertEquals(orderId, failed.orderId());
            assertEquals("PAYMENT_DECLINED", failed.reason());
        }
    }

    @Test
    void retriesTransientErrorAndRoutesToDeadLetterTopic() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                orderId,
                "error-timeout",
                List.of(new OrderItemPayload("SKU-MOUSE", 1, 5000L)),
                5000L,
                "corr-pay-dlt",
                Instant.now()
        );

        try (Consumer<String, String> dltConsumer = createConsumer(KafkaTopics.dltOf(KafkaTopics.ORDERS_CREATED))) {
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(event), "corr-pay-dlt");

            ConsumerRecord<String, String> dltRecord = KafkaTestUtils.getSingleRecord(
                    dltConsumer, KafkaTopics.dltOf(KafkaTopics.ORDERS_CREATED), Duration.ofSeconds(10));
            assertEquals(orderId.toString(), dltRecord.key());
        }
    }

    @Test
    void refundsApprovedPaymentWhenInventoryReservationFails() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(),
                orderId,
                "cust-refund",
                List.of(new OrderItemPayload("SKU-MONITOR", 1, 20000L)),
                20000L,
                "corr-refund",
                Instant.now()
        );
        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(orderEvent), "corr-refund");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(PaymentStatus.APPROVED, paymentRepository.findByOrderId(orderId).orElseThrow().getStatus()));

        InventoryReservationFailedEvent invFailed = new InventoryReservationFailedEvent(
                UUID.randomUUID(), orderId, "SKU-MONITOR", "INSUFFICIENT_STOCK: SKU-MONITOR", "corr-refund", Instant.now()
        );

        try (Consumer<String, String> refundConsumer = createConsumer(KafkaTopics.PAYMENTS_REFUNDED)) {
            send(KafkaTopics.INVENTORY_RESERVATION_FAILED, orderId.toString(),
                    objectMapper.writeValueAsString(invFailed), "corr-refund");

            ConsumerRecord<String, String> refundRecord = KafkaTestUtils.getSingleRecord(
                    refundConsumer, KafkaTopics.PAYMENTS_REFUNDED, Duration.ofSeconds(10));
            PaymentRefundedEvent refunded = objectMapper.readValue(refundRecord.value(), PaymentRefundedEvent.class);
            assertEquals(orderId, refunded.orderId());
            assertEquals("INSUFFICIENT_STOCK: SKU-MONITOR", refunded.reason());

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                var saved = paymentRepository.findByOrderId(orderId).orElseThrow();
                assertEquals(PaymentStatus.REFUNDED, saved.getStatus());
                assertEquals("INSUFFICIENT_STOCK: SKU-MONITOR", saved.getRefundReason());
            });
        }
    }

    @Test
    void skipsPaymentWhenInventoryReservationFailedArrivesBeforeOrderCreated() throws Exception {
        UUID orderId = UUID.randomUUID();
        InventoryReservationFailedEvent invFailed = new InventoryReservationFailedEvent(
                UUID.randomUUID(), orderId, "SKU-MONITOR", "INSUFFICIENT_STOCK: SKU-MONITOR", "corr-pre-cancel", Instant.now()
        );
        send(KafkaTopics.INVENTORY_RESERVATION_FAILED, orderId.toString(),
                objectMapper.writeValueAsString(invFailed), "corr-pre-cancel");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(PaymentStatus.CANCELLED_BEFORE_PAYMENT,
                        paymentRepository.findByOrderId(orderId).orElseThrow().getStatus()));

        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(),
                orderId,
                "cust-late-order",
                List.of(new OrderItemPayload("SKU-MONITOR", 1, 20000L)),
                20000L,
                "corr-pre-cancel",
                Instant.now()
        );

        try (Consumer<String, String> approvedConsumer = createConsumer(KafkaTopics.PAYMENTS_APPROVED)) {
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(),
                    objectMapper.writeValueAsString(orderEvent), "corr-pre-cancel");

            await().during(Duration.ofMillis(700)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
                var saved = paymentRepository.findByOrderId(orderId).orElseThrow();
                assertEquals(PaymentStatus.CANCELLED_BEFORE_PAYMENT, saved.getStatus());
            });

            var records = approvedConsumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> rec : records) {
                if (orderId.toString().equals(rec.key())) {
                    throw new AssertionError("Unexpected PaymentApproved emitted for pre-cancelled orderId=" + orderId);
                }
            }
        }
    }

    private Consumer<String, String> createConsumer(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "test-payment-" + UUID.randomUUID(), "true", embeddedKafkaBroker);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(props).createConsumer();
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private ConsumerRecord<String, String> awaitRecordForKey(
            Consumer<String, String> consumer,
            String expectedKey,
            Duration timeout
    ) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> rec : records) {
                if (expectedKey.equals(rec.key())) {
                    return rec;
                }
            }
        }
        throw new AssertionError("Timed out waiting for record with key=" + expectedKey);
    }

    private void send(String topic, String key, String value, String correlationId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        record.headers().add(CorrelationHeaders.HEADER_NAME, correlationId.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record);
    }
}
