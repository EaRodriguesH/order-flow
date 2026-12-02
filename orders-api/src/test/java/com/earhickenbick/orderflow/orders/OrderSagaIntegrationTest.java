package com.earhickenbick.orderflow.orders;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.orders.api.CreateOrderRequest;
import com.earhickenbick.orderflow.orders.domain.OrderStatus;
import com.earhickenbick.orderflow.orders.repository.OrderRepository;
import com.earhickenbick.orderflow.orders.repository.ProcessedEventRepository;
import com.earhickenbick.orderflow.orders.service.OrderService;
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
        KafkaTopics.INVENTORY_RESERVATION_FAILED,
        "payments.approved.dlt"
})
class OrderSagaIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void updatesOrderToPaidAndIgnoresDuplicatePaymentApprovedEvent() throws Exception {
        CreateOrderRequest request = new CreateOrderRequest(
                "cust-paid",
                List.of(new CreateOrderRequest.CreateOrderItemRequest("SKU-KEYBOARD", 1, 10000L))
        );
        UUID orderId = orderService.createOrder(request, null, "corr-paid").order().id();
        UUID eventId = UUID.randomUUID();
        PaymentApprovedEvent event = new PaymentApprovedEvent(
                eventId, orderId, UUID.randomUUID(), "cust-paid", 10000L, "corr-paid", Instant.now()
        );
        String payload = objectMapper.writeValueAsString(event);

        sendWithCorrelation(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), payload, "corr-paid");
        sendWithCorrelation(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), payload, "corr-paid");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertEquals(OrderStatus.PAID, orderRepository.findById(orderId).orElseThrow().getStatus());
            assertEquals(true, processedEventRepository.existsById(eventId.toString()));
        });
    }

    @Test
    void cancelsOrderOnPaymentFailed() throws Exception {
        CreateOrderRequest request = new CreateOrderRequest(
                "decline-user",
                List.of(new CreateOrderRequest.CreateOrderItemRequest("SKU-MOUSE", 1, 5000L))
        );
        UUID orderId = orderService.createOrder(request, null, "corr-cancel").order().id();
        PaymentFailedEvent event = new PaymentFailedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "decline-user",
                5000L, "PAYMENT_DECLINED", "corr-cancel", Instant.now()
        );

        sendWithCorrelation(
                KafkaTopics.PAYMENTS_FAILED,
                orderId.toString(),
                objectMapper.writeValueAsString(event),
                "corr-cancel"
        );

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var order = orderRepository.findById(orderId).orElseThrow();
            assertEquals(OrderStatus.CANCELLED, order.getStatus());
            assertEquals("PAYMENT_DECLINED", order.getCancellationReason());
        });
    }

    @Test
    void routesMalformedPaymentEventToDeadLetterTopic() {
        String key = "bad-key-" + UUID.randomUUID();
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-orders-dlt-" + UUID.randomUUID(), "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> dltConsumer =
                     new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            dltConsumer.subscribe(List.of(KafkaTopics.dltOf(KafkaTopics.PAYMENTS_APPROVED)));
            kafkaTemplate.send(KafkaTopics.PAYMENTS_APPROVED, key, "{not-valid-json");

            ConsumerRecord<String, String> dltRecord = awaitRecordForKey(
                    dltConsumer, key, Duration.ofSeconds(10));
            assertEquals("{not-valid-json", dltRecord.value());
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

    private void sendWithCorrelation(String topic, String key, String value, String correlationId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        record.headers().add(CorrelationHeaders.HEADER_NAME, correlationId.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record);
    }
}
