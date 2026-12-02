package com.earhickenbick.orderflow.inventory;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.InventoryReleasedEvent;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.OrderItemPayload;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.inventory.domain.InventoryItemEntity;
import com.earhickenbick.orderflow.inventory.domain.ReservationStatus;
import com.earhickenbick.orderflow.inventory.repository.InventoryItemRepository;
import com.earhickenbick.orderflow.inventory.repository.InventoryReservationRepository;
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
        KafkaTopics.INVENTORY_RESERVED,
        KafkaTopics.INVENTORY_RELEASED,
        KafkaTopics.INVENTORY_RESERVATION_FAILED,
        "orders.created.dlt"
})
class InventoryServiceKafkaIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private InventoryItemRepository itemRepository;

    @Autowired
    private InventoryReservationRepository reservationRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void reservesStockOnOrderCreatedAndReleasesOnPaymentFailedIdempotently() throws Exception {
        String sku = "SKU-COMP-" + UUID.randomUUID().toString().substring(0, 8);
        itemRepository.save(new InventoryItemEntity(sku, 10, Instant.now()));

        UUID orderId = UUID.randomUUID();
        UUID orderEventId = UUID.randomUUID();
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                orderEventId, orderId, "decline-cust",
                List.of(new OrderItemPayload(sku, 3, 2000L)), 6000L, "corr-comp", Instant.now()
        );
        String orderPayload = objectMapper.writeValueAsString(orderEvent);

        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), orderPayload, "corr-comp");
        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), orderPayload, "corr-comp");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            InventoryItemEntity item = itemRepository.findById(sku).orElseThrow();
            assertEquals(7, item.getAvailableQuantity());
            assertEquals(3, item.getReservedQuantity());
            assertEquals(ReservationStatus.RESERVED, reservationRepository.findByOrderId(orderId).orElseThrow().getStatus());
        });

        UUID failEventId = UUID.randomUUID();
        PaymentFailedEvent failEvent = new PaymentFailedEvent(
                failEventId, orderId, UUID.randomUUID(), "decline-cust",
                6000L, "PAYMENT_DECLINED", "corr-comp", Instant.now()
        );
        String failPayload = objectMapper.writeValueAsString(failEvent);

        try (Consumer<String, String> releasedConsumer = createConsumer(KafkaTopics.INVENTORY_RELEASED)) {
            send(KafkaTopics.PAYMENTS_FAILED, orderId.toString(), failPayload, "corr-comp");
            send(KafkaTopics.PAYMENTS_FAILED, orderId.toString(), failPayload, "corr-comp");

            ConsumerRecord<String, String> releasedRecord = awaitRecordForKey(
                    releasedConsumer, orderId.toString(), Duration.ofSeconds(10));
            InventoryReleasedEvent released = objectMapper.readValue(releasedRecord.value(), InventoryReleasedEvent.class);
            assertEquals(orderId, released.orderId());
            assertEquals("PAYMENT_DECLINED", released.reason());

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                InventoryItemEntity item = itemRepository.findById(sku).orElseThrow();
                assertEquals(10, item.getAvailableQuantity());
                assertEquals(0, item.getReservedQuantity());
                assertEquals(ReservationStatus.RELEASED, reservationRepository.findByOrderId(orderId).orElseThrow().getStatus());
            });
        }
    }

    @Test
    void confirmsReservationOnPaymentApproved() throws Exception {
        String sku = "SKU-CONF-" + UUID.randomUUID().toString().substring(0, 8);
        itemRepository.save(new InventoryItemEntity(sku, 10, Instant.now()));

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(), orderId, "cust-ok",
                List.of(new OrderItemPayload(sku, 4, 2000L)), 8000L, "corr-conf", Instant.now()
        );
        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(orderEvent), "corr-conf");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(ReservationStatus.RESERVED, reservationRepository.findByOrderId(orderId).orElseThrow().getStatus()));

        PaymentApprovedEvent approvedEvent = new PaymentApprovedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "cust-ok", 8000L, "corr-conf", Instant.now()
        );
        send(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), objectMapper.writeValueAsString(approvedEvent), "corr-conf");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            InventoryItemEntity item = itemRepository.findById(sku).orElseThrow();
            assertEquals(6, item.getAvailableQuantity());
            assertEquals(0, item.getReservedQuantity());
            assertEquals(ReservationStatus.CONFIRMED, reservationRepository.findByOrderId(orderId).orElseThrow().getStatus());
        });
    }

    @Test
    void handlesOutOfOrderPaymentFailedBeforeOrderCreated() throws Exception {
        String sku = "SKU-OOO-" + UUID.randomUUID().toString().substring(0, 8);
        itemRepository.save(new InventoryItemEntity(sku, 5, Instant.now()));

        UUID orderId = UUID.randomUUID();
        PaymentFailedEvent failEvent = new PaymentFailedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "decline-ooo",
                2000L, "PAYMENT_DECLINED", "corr-ooo", Instant.now()
        );
        send(KafkaTopics.PAYMENTS_FAILED, orderId.toString(), objectMapper.writeValueAsString(failEvent), "corr-ooo");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(ReservationStatus.CANCELLED_BEFORE_RESERVATION,
                        reservationRepository.findByOrderId(orderId).orElseThrow().getStatus()));

        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(), orderId, "decline-ooo",
                List.of(new OrderItemPayload(sku, 2, 1000L)), 2000L, "corr-ooo", Instant.now()
        );
        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(orderEvent), "corr-ooo");

        await().during(Duration.ofMillis(600)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            InventoryItemEntity item = itemRepository.findById(sku).orElseThrow();
            assertEquals(5, item.getAvailableQuantity());
            assertEquals(0, item.getReservedQuantity());
        });
    }

    @Test
    void handlesOutOfOrderPaymentApprovedBeforeOrderCreated() throws Exception {
        String sku = "SKU-PREAPP-" + UUID.randomUUID().toString().substring(0, 8);
        itemRepository.save(new InventoryItemEntity(sku, 10, Instant.now()));

        UUID orderId = UUID.randomUUID();
        PaymentApprovedEvent approvedEvent = new PaymentApprovedEvent(
                UUID.randomUUID(), orderId, UUID.randomUUID(), "cust-preapp",
                4000L, "corr-preapp", Instant.now()
        );
        send(KafkaTopics.PAYMENTS_APPROVED, orderId.toString(), objectMapper.writeValueAsString(approvedEvent), "corr-preapp");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(ReservationStatus.PAYMENT_APPROVED_BEFORE_RESERVATION,
                        reservationRepository.findByOrderId(orderId).orElseThrow().getStatus()));

        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(), orderId, "cust-preapp",
                List.of(new OrderItemPayload(sku, 3, 1000L)), 3000L, "corr-preapp", Instant.now()
        );
        send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(orderEvent), "corr-preapp");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            InventoryItemEntity item = itemRepository.findById(sku).orElseThrow();
            assertEquals(7, item.getAvailableQuantity());
            assertEquals(0, item.getReservedQuantity());
            assertEquals(ReservationStatus.CONFIRMED, reservationRepository.findByOrderId(orderId).orElseThrow().getStatus());
        });
    }

    @Test
    void publishesReservationFailedWhenStockIsInsufficient() throws Exception {
        String sku = "SKU-LOW-" + UUID.randomUUID().toString().substring(0, 8);
        itemRepository.save(new InventoryItemEntity(sku, 1, Instant.now()));

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(), orderId, "cust-low",
                List.of(new OrderItemPayload(sku, 5, 1000L)), 5000L, "corr-low", Instant.now()
        );

        try (Consumer<String, String> failedConsumer = createConsumer(KafkaTopics.INVENTORY_RESERVATION_FAILED)) {
            send(KafkaTopics.ORDERS_CREATED, orderId.toString(), objectMapper.writeValueAsString(orderEvent), "corr-low");

            ConsumerRecord<String, String> failedRecord = awaitRecordForKey(
                    failedConsumer, orderId.toString(), Duration.ofSeconds(10));
            InventoryReservationFailedEvent failed = objectMapper.readValue(
                    failedRecord.value(), InventoryReservationFailedEvent.class);
            assertEquals(orderId, failed.orderId());
            assertEquals(sku, failed.sku());
        }
    }

    @Test
    void routesMalformedOrderEventToDlt() {
        String key = "bad-key-" + UUID.randomUUID();
        try (Consumer<String, String> dltConsumer = createConsumer(KafkaTopics.dltOf(KafkaTopics.ORDERS_CREATED))) {
            kafkaTemplate.send(KafkaTopics.ORDERS_CREATED, key, "invalid-json");
            ConsumerRecord<String, String> dltRecord = awaitRecordForKey(
                    dltConsumer, key, Duration.ofSeconds(10));
            assertEquals("invalid-json", dltRecord.value());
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

    private Consumer<String, String> createConsumer(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "test-inventory-" + UUID.randomUUID(), "true", embeddedKafkaBroker);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(props).createConsumer();
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private void send(String topic, String key, String value, String correlationId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        record.headers().add(CorrelationHeaders.HEADER_NAME, correlationId.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record);
    }
}
