package com.earhickenbick.orderflow.notification;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.InventoryReleasedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.events.PaymentRefundedEvent;
import com.earhickenbick.orderflow.notification.repository.NotificationRepository;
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
        KafkaTopics.PAYMENTS_APPROVED,
        KafkaTopics.PAYMENTS_FAILED,
        KafkaTopics.PAYMENTS_REFUNDED,
        KafkaTopics.INVENTORY_RELEASED,
        KafkaTopics.INVENTORY_RESERVATION_FAILED,
        "payments.approved.dlt"
})
class NotificationServiceKafkaIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private NotificationRepository notificationRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void recordsNotificationsIdempotentlyForFinalSagaEvents() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID approvedEventId = UUID.randomUUID();
        PaymentApprovedEvent approved = new PaymentApprovedEvent(
                approvedEventId, orderId, UUID.randomUUID(), "cust-notify",
                25000L, "corr-notif-1", Instant.now()
        );
        String payload = objectMapper.writeValueAsString(approved);

        send(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), payload, "corr-notif-1");
        send(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), payload, "corr-notif-1");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var list = notificationRepository.findByOrderIdOrderByCreatedAtAsc(orderId);
            assertEquals(1, list.size());
            assertEquals("ORDER_PAID", list.get(0).getNotificationType());
            assertEquals("corr-notif-1", list.get(0).getCorrelationId());
        });
    }

    @Test
    void recordsCompensationNotificationsForPaymentFailedAndInventoryReleased() throws Exception {
        UUID orderId = UUID.randomUUID();
        PaymentFailedEvent failed = new PaymentFailedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "decline-notify",
                5000L, "PAYMENT_DECLINED", "corr-notif-2", Instant.now()
        );
        InventoryReleasedEvent released = new InventoryReleasedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(),
                "PAYMENT_DECLINED", "corr-notif-2", Instant.now()
        );

        send(KafkaTopics.PAYMENTS_FAILED, orderId.toString(), objectMapper.writeValueAsString(failed), "corr-notif-2");
        send(KafkaTopics.INVENTORY_RELEASED, orderId.toString(), objectMapper.writeValueAsString(released), "corr-notif-2");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var list = notificationRepository.findByOrderIdOrderByCreatedAtAsc(orderId);
            assertEquals(2, list.size());
        });
    }

    @Test
    void recordsPaymentRefundedNotification() throws Exception {
        UUID orderId = UUID.randomUUID();
        PaymentRefundedEvent refunded = new PaymentRefundedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "cust-refund",
                20000L, "INSUFFICIENT_STOCK: SKU-MONITOR", "corr-notif-refund", Instant.now()
        );

        send(KafkaTopics.PAYMENTS_REFUNDED, orderId.toString(), objectMapper.writeValueAsString(refunded), "corr-notif-refund");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var list = notificationRepository.findByOrderIdOrderByCreatedAtAsc(orderId);
            assertEquals(1, list.size());
            assertEquals("PAYMENT_REFUNDED", list.get(0).getNotificationType());
        });
    }

    @Test
    void routesMalformedMessageToDeadLetterTopic() {
        String key = "bad-key-" + UUID.randomUUID();
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "test-notif-dlt-" + UUID.randomUUID(), "true", embeddedKafkaBroker);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> dltConsumer =
                     new DefaultKafkaConsumerFactory<String, String>(props).createConsumer()) {
            dltConsumer.subscribe(List.of(KafkaTopics.dltOf(KafkaTopics.PAYMENTS_APPROVED)));
            kafkaTemplate.send(KafkaTopics.PAYMENTS_APPROVED, key, "{corrupt");

            ConsumerRecord<String, String> dltRecord = awaitRecordForKey(
                    dltConsumer, key, Duration.ofSeconds(10));
            assertEquals("{corrupt", dltRecord.value());
        }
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
