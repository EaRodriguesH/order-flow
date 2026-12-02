package com.earhickenbick.orderflow.inventory.service;

import com.earhickenbick.orderflow.events.CorrelationHeaders;
import com.earhickenbick.orderflow.events.DeterministicEventIds;
import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.InventoryReleasedEvent;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.InventoryReservedEvent;
import com.earhickenbick.orderflow.events.KafkaTopics;
import com.earhickenbick.orderflow.events.OrderCreatedEvent;
import com.earhickenbick.orderflow.events.OrderItemPayload;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.inventory.domain.InventoryItemEntity;
import com.earhickenbick.orderflow.inventory.domain.InventoryReservationEntity;
import com.earhickenbick.orderflow.inventory.domain.ProcessedEventEntity;
import com.earhickenbick.orderflow.inventory.domain.ReservationStatus;
import com.earhickenbick.orderflow.inventory.repository.InventoryItemRepository;
import com.earhickenbick.orderflow.inventory.repository.InventoryReservationRepository;
import com.earhickenbick.orderflow.inventory.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final InventoryItemRepository itemRepository;
    private final InventoryReservationRepository reservationRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final Clock clock;

    public InventoryService(
            InventoryItemRepository itemRepository,
            InventoryReservationRepository reservationRepository,
            ProcessedEventRepository processedEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            Clock clock
    ) {
        this.itemRepository = itemRepository;
        this.reservationRepository = reservationRepository;
        this.processedEventRepository = processedEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
    }

    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null || event.items() == null || event.items().isEmpty()) {
            throw new IllegalArgumentException("OrderCreatedEvent missing required fields");
        }
        if (!recordProcessedEvent(event.eventId(), EventTypes.ORDER_CREATED)) {
            return;
        }

        Optional<InventoryReservationEntity> existingOpt = reservationRepository.findByOrderId(event.orderId());
        InventoryReservationEntity preApproved = null;
        if (existingOpt.isPresent()) {
            if (existingOpt.get().getStatus() == ReservationStatus.PAYMENT_APPROVED_BEFORE_RESERVATION) {
                preApproved = existingOpt.get();
            } else {
                log.info("Reservation already exists for orderId={} status={}, skipping",
                        event.orderId(), existingOpt.get().getStatus());
                return;
            }
        }

        Map<String, Integer> requestedBySku = aggregateBySku(event.items());
        Instant now = clock.instant();
        UUID reservationId = preApproved != null ? preApproved.getId() : UUID.randomUUID();
        String itemsJson = writeItemsJson(requestedBySku);

        Map<String, InventoryItemEntity> loadedItems = new LinkedHashMap<>();
        for (Map.Entry<String, Integer> entry : requestedBySku.entrySet()) {
            String sku = entry.getKey();
            int qty = entry.getValue();
            Optional<InventoryItemEntity> itemOpt = itemRepository.findById(sku);
            if (itemOpt.isEmpty() || !itemOpt.get().canReserve(qty)) {
                String reason = itemOpt.isEmpty()
                        ? "SKU_NOT_FOUND: " + sku
                        : "INSUFFICIENT_STOCK: " + sku;
                if (preApproved != null) {
                    preApproved.updateFromPreApproved(ReservationStatus.FAILED, itemsJson, reason, now);
                    reservationRepository.save(preApproved);
                } else {
                    reservationRepository.save(new InventoryReservationEntity(
                            reservationId,
                            event.orderId(),
                            ReservationStatus.FAILED,
                            itemsJson,
                            reason,
                            correlationId,
                            now
                    ));
                }
                publishEvent(
                        KafkaTopics.INVENTORY_RESERVATION_FAILED,
                        event.orderId().toString(),
                        new InventoryReservationFailedEvent(
                                DeterministicEventIds.forOrder(event.orderId(), EventTypes.INVENTORY_RESERVATION_FAILED),
                                event.orderId(),
                                sku,
                                reason,
                                correlationId,
                                now
                        ),
                        correlationId
                );
                meterRegistry.counter("orderflow.inventory.reservation_failed").increment();
                log.info("Inventory reservation FAILED orderId={} reason={}", event.orderId(), reason);
                return;
            }
            loadedItems.put(sku, itemOpt.get());
        }

        for (Map.Entry<String, Integer> entry : requestedBySku.entrySet()) {
            InventoryItemEntity item = loadedItems.get(entry.getKey());
            item.reserve(entry.getValue(), now);
            if (preApproved != null) {
                item.confirm(entry.getValue(), now);
            }
            itemRepository.save(item);
        }

        if (preApproved != null) {
            preApproved.updateFromPreApproved(ReservationStatus.CONFIRMED, itemsJson, null, now);
            reservationRepository.save(preApproved);
            meterRegistry.counter("orderflow.inventory.confirmed").increment();
            log.info("Inventory reserved and immediately CONFIRMED (pre-approved) reservationId={} orderId={}",
                    reservationId, event.orderId());
        } else {
            reservationRepository.save(new InventoryReservationEntity(
                    reservationId,
                    event.orderId(),
                    ReservationStatus.RESERVED,
                    itemsJson,
                    null,
                    correlationId,
                    now
            ));
            meterRegistry.counter("orderflow.inventory.reserved").increment();
            log.info("Inventory RESERVED reservationId={} orderId={}", reservationId, event.orderId());
        }

        publishEvent(
                KafkaTopics.INVENTORY_RESERVED,
                event.orderId().toString(),
                new InventoryReservedEvent(
                        DeterministicEventIds.forOrder(event.orderId(), EventTypes.INVENTORY_RESERVED),
                        event.orderId(),
                        reservationId,
                        correlationId,
                        now
                ),
                correlationId
        );
    }

    @Transactional
    public void handlePaymentApproved(PaymentApprovedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentApprovedEvent missing required fields");
        }
        if (!recordProcessedEvent(event.eventId(), EventTypes.PAYMENT_APPROVED)) {
            return;
        }

        Instant now = clock.instant();
        Optional<InventoryReservationEntity> reservationOpt = reservationRepository.findByOrderId(event.orderId());
        if (reservationOpt.isEmpty()) {
            InventoryReservationEntity preApproved = new InventoryReservationEntity(
                    UUID.randomUUID(),
                    event.orderId(),
                    ReservationStatus.PAYMENT_APPROVED_BEFORE_RESERVATION,
                    "{}",
                    null,
                    correlationId,
                    now
            );
            reservationRepository.save(preApproved);
            log.info("Recorded out-of-order payment approval before reservation for orderId={}", event.orderId());
            return;
        }

        InventoryReservationEntity reservation = reservationOpt.get();
        if (reservation.getStatus() != ReservationStatus.RESERVED) {
            log.info("Skipping confirmation for orderId={} in status={}", event.orderId(), reservation.getStatus());
            return;
        }

        Map<String, Integer> quantities = readItemsJson(reservation.getItemsJson());
        for (Map.Entry<String, Integer> entry : quantities.entrySet()) {
            itemRepository.findById(entry.getKey()).ifPresent(item -> {
                item.confirm(entry.getValue(), now);
                itemRepository.save(item);
            });
        }
        reservation.markConfirmed(now);
        reservationRepository.save(reservation);
        meterRegistry.counter("orderflow.inventory.confirmed").increment();
        log.info("Inventory reservation CONFIRMED orderId={}", event.orderId());
    }

    @Transactional
    public void handlePaymentFailed(PaymentFailedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentFailedEvent missing required fields");
        }
        if (!recordProcessedEvent(event.eventId(), EventTypes.PAYMENT_FAILED)) {
            return;
        }

        Instant now = clock.instant();
        Optional<InventoryReservationEntity> reservationOpt = reservationRepository.findByOrderId(event.orderId());
        if (reservationOpt.isEmpty()) {
            InventoryReservationEntity preCancelled = new InventoryReservationEntity(
                    UUID.randomUUID(),
                    event.orderId(),
                    ReservationStatus.CANCELLED_BEFORE_RESERVATION,
                    "{}",
                    event.reason(),
                    correlationId,
                    now
            );
            reservationRepository.save(preCancelled);
            log.info("Recorded out-of-order cancellation before reservation for orderId={}", event.orderId());
            return;
        }

        InventoryReservationEntity reservation = reservationOpt.get();
        if (reservation.getStatus() != ReservationStatus.RESERVED) {
            log.info("Reservation not in RESERVED state for orderId={} status={}, nothing to release",
                    event.orderId(), reservation.getStatus());
            return;
        }

        Map<String, Integer> quantities = readItemsJson(reservation.getItemsJson());
        for (Map.Entry<String, Integer> entry : quantities.entrySet()) {
            itemRepository.findById(entry.getKey()).ifPresent(item -> {
                item.release(entry.getValue(), now);
                itemRepository.save(item);
            });
        }

        reservation.markReleased(event.reason(), now);
        reservationRepository.save(reservation);

        publishEvent(
                KafkaTopics.INVENTORY_RELEASED,
                event.orderId().toString(),
                new InventoryReleasedEvent(
                        DeterministicEventIds.forOrder(event.orderId(), EventTypes.INVENTORY_RELEASED),
                        event.orderId(),
                        reservation.getId(),
                        event.reason(),
                        correlationId,
                        now
                ),
                correlationId
        );
        meterRegistry.counter("orderflow.inventory.released").increment();
        log.info("Inventory RELEASED reservationId={} orderId={} reason={}",
                reservation.getId(), event.orderId(), event.reason());
    }

    @Transactional
    public InventoryItemEntity upsertStock(String sku, int quantity) {
        Instant now = clock.instant();
        String trimmedSku = sku.trim();
        return itemRepository.findById(trimmedSku)
                .map(existing -> {
                    existing.restock(quantity, now);
                    return itemRepository.save(existing);
                })
                .orElseGet(() -> itemRepository.save(new InventoryItemEntity(trimmedSku, quantity, now)));
    }

    @Transactional(readOnly = true)
    public Optional<InventoryItemEntity> findItem(String sku) {
        return itemRepository.findById(sku);
    }

    @Transactional(readOnly = true)
    public List<InventoryItemEntity> listItems() {
        return itemRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Optional<InventoryReservationEntity> findReservationByOrderId(UUID orderId) {
        return reservationRepository.findByOrderId(orderId);
    }

    private Map<String, Integer> aggregateBySku(List<OrderItemPayload> items) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (OrderItemPayload item : items) {
            if (item.sku() == null || item.sku().isBlank() || item.quantity() <= 0) {
                throw new IllegalArgumentException("Invalid order item in OrderCreatedEvent");
            }
            map.merge(item.sku().trim(), item.quantity(), Math::addExact);
        }
        return map;
    }

    private boolean recordProcessedEvent(UUID eventId, String eventType) {
        String id = eventId.toString();
        if (processedEventRepository.existsById(id)) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "inventory-service").increment();
            log.info("Duplicate event ignored eventId={} eventType={}", id, eventType);
            return false;
        }
        try {
            processedEventRepository.saveAndFlush(new ProcessedEventEntity(id, eventType, clock.instant()));
            return true;
        } catch (DataIntegrityViolationException ex) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "inventory-service").increment();
            log.info("Concurrent duplicate event ignored eventId={} eventType={}", id, eventType);
            return false;
        }
    }

    private String writeItemsJson(Map<String, Integer> items) {
        try {
            return objectMapper.writeValueAsString(items);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize reservation items", ex);
        }
    }

    private Map<String, Integer> readItemsJson(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<>() {
            });
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize reservation items", ex);
        }
    }

    private void publishEvent(String topic, String key, Object payloadObj, String correlationId) {
        try {
            String json = objectMapper.writeValueAsString(payloadObj);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
            record.headers().add(CorrelationHeaders.HEADER_NAME, correlationId.getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize inventory event", ex);
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("Failed to publish inventory event to Kafka", ex);
        }
    }
}
