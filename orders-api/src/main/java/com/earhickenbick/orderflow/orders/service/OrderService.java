package com.earhickenbick.orderflow.orders.service;

import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.OrderItemPayload;
import com.earhickenbick.orderflow.orders.api.CreateOrderRequest;
import com.earhickenbick.orderflow.orders.api.OrderResponse;
import com.earhickenbick.orderflow.orders.domain.OrderEntity;
import com.earhickenbick.orderflow.orders.domain.OrderItemEntity;
import com.earhickenbick.orderflow.orders.domain.OutboxEventEntity;
import com.earhickenbick.orderflow.orders.domain.ProcessedEventEntity;
import com.earhickenbick.orderflow.orders.repository.OrderRepository;
import com.earhickenbick.orderflow.orders.repository.OutboxEventRepository;
import com.earhickenbick.orderflow.orders.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final Clock clock;
    private final TransactionTemplate transactionTemplate;

    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            ProcessedEventRepository processedEventRepository,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            Clock clock,
            PlatformTransactionManager transactionManager
    ) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.processedEventRepository = processedEventRepository;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public record CreateOrderResult(OrderResponse order, boolean replayed) {
    }

    public CreateOrderResult createOrder(
            CreateOrderRequest request,
            String idempotencyKey,
            String correlationId
    ) {
        String normalizedKey = normalizeIdempotencyKey(idempotencyKey);
        String requestHash = hashRequest(request);

        try {
            return transactionTemplate.execute(status ->
                    createOrderInTransaction(request, normalizedKey, requestHash, correlationId));
        } catch (DataIntegrityViolationException ex) {
            if (normalizedKey == null) {
                throw ex;
            }
            return transactionTemplate.execute(status ->
                    resolveIdempotencyConflict(normalizedKey, requestHash, ex));
        }
    }

    private CreateOrderResult createOrderInTransaction(
            CreateOrderRequest request,
            String normalizedKey,
            String requestHash,
            String correlationId
    ) {
        if (normalizedKey != null) {
            Optional<OrderEntity> existing = orderRepository.findByIdempotencyKey(normalizedKey);
            if (existing.isPresent()) {
                return buildReplayOrConflict(existing.get(), normalizedKey, requestHash);
            }
        }

        Instant now = clock.instant();
        UUID orderId = UUID.randomUUID();
        long totalAmountCents = calculateTotal(request.items());

        OrderEntity order = new OrderEntity(
                orderId,
                request.customerId().trim(),
                totalAmountCents,
                correlationId,
                normalizedKey,
                requestHash,
                now
        );

        List<OrderItemPayload> eventItems = request.items().stream()
                .map(item -> {
                    String sku = item.sku().trim();
                    order.addItem(new OrderItemEntity(
                            UUID.randomUUID(),
                            sku,
                            item.quantity(),
                            item.unitPriceCents()
                    ));
                    return new OrderItemPayload(sku, item.quantity(), item.unitPriceCents());
                })
                .toList();

        orderRepository.saveAndFlush(order);

        UUID eventId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                eventId,
                orderId,
                order.getCustomerId(),
                eventItems,
                totalAmountCents,
                correlationId,
                now
        );

        String payload = serializeEvent(event);
        OutboxEventEntity outbox = new OutboxEventEntity(
                eventId,
                orderId.toString(),
                EventTypes.ORDER_CREATED,
                KafkaTopics.ORDERS_CREATED,
                payload,
                correlationId,
                now
        );
        outboxEventRepository.saveAndFlush(outbox);

        meterRegistry.counter("orderflow.orders.created").increment();
        log.info("Order created orderId={} totalAmountCents={} outboxEventId={}", orderId, totalAmountCents, eventId);
        return new CreateOrderResult(OrderResponse.from(order), false);
    }

    private CreateOrderResult resolveIdempotencyConflict(
            String normalizedKey,
            String requestHash,
            DataIntegrityViolationException originalEx
    ) {
        OrderEntity existing = orderRepository.findByIdempotencyKey(normalizedKey)
                .orElseThrow(() -> originalEx);
        return buildReplayOrConflict(existing, normalizedKey, requestHash);
    }

    private CreateOrderResult buildReplayOrConflict(
            OrderEntity found,
            String normalizedKey,
            String requestHash
    ) {
        if (!requestHash.equals(found.getRequestHash())) {
            throw new IdempotencyConflictException(normalizedKey);
        }
        log.info("Idempotent replay for orderId={} key={}", found.getId(), normalizedKey);
        return new CreateOrderResult(OrderResponse.from(found), true);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        OrderEntity order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> listOrders() {
        return orderRepository.findAll(Sort.by(Sort.Direction.DESC, "createdAt")).stream()
                .map(OrderResponse::from)
                .toList();
    }

    @Transactional
    public void handlePaymentApproved(UUID eventId, UUID orderId) {
        if (!recordProcessedEvent(eventId, EventTypes.PAYMENT_APPROVED)) {
            return;
        }
        orderRepository.findById(orderId).ifPresentOrElse(order -> {
            if (order.markPaid(clock.instant())) {
                orderRepository.save(order);
                meterRegistry.counter("orderflow.orders.paid").increment();
                log.info("Order marked PAID orderId={}", orderId);
            } else {
                log.info("Ignoring PaymentApproved for orderId={} in status={}", orderId, order.getStatus());
            }
        }, () -> log.warn("Received PaymentApproved for unknown orderId={}", orderId));
    }

    @Transactional
    public void handleOrderCancellation(UUID eventId, String eventType, UUID orderId, String reason) {
        if (!recordProcessedEvent(eventId, eventType)) {
            return;
        }
        orderRepository.findById(orderId).ifPresentOrElse(order -> {
            if (order.markCancelled(reason, clock.instant())) {
                orderRepository.save(order);
                meterRegistry.counter("orderflow.orders.cancelled").increment();
                log.info("Order marked CANCELLED orderId={} reason={}", orderId, reason);
            } else {
                log.info("Order already CANCELLED orderId={}", orderId);
            }
        }, () -> log.warn("Received {} for unknown orderId={}", eventType, orderId));
    }

    private boolean recordProcessedEvent(UUID eventId, String eventType) {
        String id = eventId.toString();
        if (processedEventRepository.existsById(id)) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "orders-api").increment();
            log.info("Duplicate event ignored eventId={} eventType={}", id, eventType);
            return false;
        }
        try {
            processedEventRepository.saveAndFlush(new ProcessedEventEntity(id, eventType, clock.instant()));
            return true;
        } catch (DataIntegrityViolationException ex) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "orders-api").increment();
            log.info("Concurrent duplicate event ignored eventId={} eventType={}", id, eventType);
            return false;
        }
    }

    private long calculateTotal(List<CreateOrderRequest.CreateOrderItemRequest> items) {
        long total = 0L;
        for (CreateOrderRequest.CreateOrderItemRequest item : items) {
            long lineTotal = Math.multiplyExact((long) item.quantity(), item.unitPriceCents());
            total = Math.addExact(total, lineTotal);
        }
        return total;
    }

    private String normalizeIdempotencyKey(String key) {
        if (key == null || key.isBlank()) {
            return null;
        }
        if (key.indexOf('\0') >= 0 || key.length() > 128) {
            throw new IllegalArgumentException("Invalid Idempotency-Key header");
        }
        return key.trim();
    }

    private String hashRequest(CreateOrderRequest request) {
        try {
            String canonical = objectMapper.writeValueAsString(request);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to hash request payload", e);
        }
    }

    private String serializeEvent(OrderCreatedEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize OrderCreatedEvent", e);
        }
    }
}
