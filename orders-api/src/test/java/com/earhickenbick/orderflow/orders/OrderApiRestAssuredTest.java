package com.earhickenbick.orderflow.orders;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.orders.domain.OutboxStatus;
import com.earhickenbick.orderflow.orders.repository.OrderRepository;
import com.earhickenbick.orderflow.orders.repository.OutboxEventRepository;
import com.earhickenbick.orderflow.orders.service.OutboxPublisher;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        KafkaTopics.ORDERS_CREATED,
        KafkaTopics.PAYMENTS_APPROVED,
        KafkaTopics.PAYMENTS_FAILED,
        KafkaTopics.INVENTORY_RESERVATION_FAILED,
        "payments.approved.dlt"
})
class OrderApiRestAssuredTest {

    @LocalServerPort
    private int port;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @BeforeEach
    void setUp() {
        RestAssured.port = port;
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void createsOrderPersistsOutboxAndPublishesOrderCreatedToKafka() {
        String body = """
                {
                  "customerId": "cust-100",
                  "items": [
                    { "sku": "SKU-KEYBOARD", "quantity": 2, "unitPriceCents": 15000 }
                  ]
                }
                """;

        String orderId = given()
                .contentType(ContentType.JSON)
                .header(CorrelationHeaders.HEADER_NAME, "corr-order-1")
                .header("Idempotency-Key", "idem-key-1")
                .body(body)
                .when()
                .post("/api/v1/orders")
                .then()
                .statusCode(201)
                .header(CorrelationHeaders.HEADER_NAME, equalTo("corr-order-1"))
                .body("id", notNullValue())
                .body("status", equalTo("PENDING"))
                .body("totalAmountCents", equalTo(30000))
                .extract()
                .path("id");

        assertEquals(1, outboxEventRepository.count());
        assertEquals(OutboxStatus.PENDING, outboxEventRepository.findAll().get(0).getStatus());

        int published = outboxPublisher.publishPendingEvents();
        assertEquals(1, published);
        assertEquals(OutboxStatus.PUBLISHED, outboxEventRepository.findAll().get(0).getStatus());

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-orders-created-" + UUID.randomUUID(), "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            consumer.subscribe(List.of(KafkaTopics.ORDERS_CREATED));
            ConsumerRecord<String, String> record = awaitRecordForKey(
                    consumer, orderId, Duration.ofSeconds(10));
            assertEquals(orderId, record.key());
            assertNotNull(record.headers().lastHeader(CorrelationHeaders.HEADER_NAME));
            assertEquals("corr-order-1", new String(
                    record.headers().lastHeader(CorrelationHeaders.HEADER_NAME).value(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void enforcesIdempotencyKeyReplayAndConflict() {
        String body = """
                {
                  "customerId": "cust-200",
                  "items": [
                    { "sku": "SKU-MOUSE", "quantity": 1, "unitPriceCents": 5000 }
                  ]
                }
                """;

        String firstId = given()
                .contentType(ContentType.JSON)
                .header("Idempotency-Key", "idem-replay-1")
                .body(body)
                .when()
                .post("/api/v1/orders")
                .then()
                .statusCode(201)
                .extract()
                .path("id");

        given()
                .contentType(ContentType.JSON)
                .header("Idempotency-Key", "idem-replay-1")
                .body(body)
                .when()
                .post("/api/v1/orders")
                .then()
                .statusCode(200)
                .header("X-Idempotent-Replay", equalTo("true"))
                .body("id", equalTo(firstId));

        assertEquals(1, outboxEventRepository.count());

        String differentBody = """
                {
                  "customerId": "cust-200",
                  "items": [
                    { "sku": "SKU-MOUSE", "quantity": 2, "unitPriceCents": 5000 }
                  ]
                }
                """;

        given()
                .contentType(ContentType.JSON)
                .header("Idempotency-Key", "idem-replay-1")
                .body(differentBody)
                .when()
                .post("/api/v1/orders")
                .then()
                .statusCode(409)
                .body("title", equalTo("Idempotency Key Conflict"));
    }

    @Test
    void rejectsInvalidPayloadsAndNulCharactersWithoutWritingOutbox() {
        String invalidBody = """
                {
                  "customerId": "bad\\u0000customer",
                  "items": [
                    { "sku": "SKU-MOUSE", "quantity": 0, "unitPriceCents": 5000 }
                  ]
                }
                """;

        given()
                .contentType(ContentType.JSON)
                .body(invalidBody)
                .when()
                .post("/api/v1/orders")
                .then()
                .statusCode(400)
                .body("title", equalTo("Invalid Request"));

        assertEquals(0, orderRepository.count());
        assertEquals(0, outboxEventRepository.count());
    }

    @Test
    void exposesOrderLookupAndActuatorHealth() {
        given()
                .when()
                .get("/api/v1/orders/" + UUID.randomUUID())
                .then()
                .statusCode(404)
                .body("title", equalTo("Order Not Found"));

        given()
                .when()
                .get("/actuator/health")
                .then()
                .statusCode(200)
                .body("status", equalTo("UP"));
    }

    @Test
    void handlesConcurrentRequestsWithSameIdempotencyKeyWithout500() throws Exception {
        String body = """
                {
                  "customerId": "cust-concurrent",
                  "items": [
                    { "sku": "SKU-HEADSET", "quantity": 1, "unitPriceCents": 9000 }
                  ]
                }
                """;
        String key = "idem-concurrent-" + UUID.randomUUID();
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            var task = (java.util.concurrent.Callable<io.restassured.response.Response>) () -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return given()
                        .contentType(ContentType.JSON)
                        .header("Idempotency-Key", key)
                        .body(body)
                        .when()
                        .post("/api/v1/orders");
            };

            Future<io.restassured.response.Response> f1 = pool.submit(task);
            Future<io.restassured.response.Response> f2 = pool.submit(task);
            ready.await(5, TimeUnit.SECONDS);
            start.countDown();

            var r1 = f1.get(15, TimeUnit.SECONDS);
            var r2 = f2.get(15, TimeUnit.SECONDS);

            assertEquals(Set.of(201, 200), Set.of(r1.statusCode(), r2.statusCode()));
            assertEquals(r1.jsonPath().getString("id"), r2.jsonPath().getString("id"));
            assertEquals(1, orderRepository.count());
            assertEquals(1, outboxEventRepository.count());
        } finally {
            pool.shutdownNow();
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
}
